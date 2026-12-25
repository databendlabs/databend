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

use std::alloc::AllocError;
use std::ptr::addr_of_mut;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::runtime::GLOBAL_MEM_STAT;
use crate::runtime::LimitMemGuard;
use crate::runtime::MemStat;
use crate::runtime::ThreadTracker;
use crate::runtime::memory::OutOfLimit;
use crate::runtime::memory::stat_buffer_global::MEM_STAT_BUFFER_SIZE;

#[thread_local]
static mut MEM_STAT_BUFFER: MemStatBuffer = MemStatBuffer::new_untracked(&GLOBAL_MEM_STAT);

/// Upper bound on thread-local recycled `Arc<MemStat>` strong references.
const MAX_CACHED_REFS: usize = 4096;

/// Lifecycle state governing whether this `MemStatBuffer` may retain `CachedStat`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BufferState {
    /// Static thread-local buffer on a thread that has not initialized `ThreadTracker`;
    /// never retains `Arc<MemStat>` because no exit destructor is registered.
    Untracked,
    /// Teardown is guaranteed (`ThreadTracker::drop` or stack `Drop`); caching is safe.
    Active,
    /// Thread exit teardown already ran; use direct relaxed atomic accounting only.
    Destroyed,
}

/// Thread-local cache of the active query's `Arc<MemStat>` and recycled raw strong
/// references (`Arc::into_raw`) returned by same-thread deallocations.
///
/// Grouping `ptr`, `stat`, and `cached_refs` into one RAII owner keeps all
/// invariants coupled:
/// - `ptr == Arc::as_ptr(&stat) as usize` uniquely identifies the cached `MemStat`
///   for as long as `self.stat` pins its allocation.
/// - `cached_refs` is the exact count of extra raw strong references to `stat`
///   owned by this cache (in addition to `self.stat`).
/// - `Drop` always drains `cached_refs` while `self.stat` still holds a strong
///   reference, so draining can never drop `MemStat` mid-loop.
struct CachedStat {
    ptr: usize,
    stat: Arc<MemStat>,
    cached_refs: usize,
}

impl CachedStat {
    fn new(stat: &Arc<MemStat>) -> Self {
        Self {
            ptr: Arc::as_ptr(stat) as usize,
            stat: stat.clone(),
            cached_refs: 0,
        }
    }

    #[inline(always)]
    fn try_take_raw_ref(&mut self, ptr: usize) -> Option<usize> {
        if self.ptr == ptr && self.cached_refs > 0 {
            self.cached_refs -= 1;
            Some(ptr)
        } else {
            None
        }
    }

    #[inline(always)]
    fn try_return_raw_ref(&mut self, ptr: usize) -> bool {
        if self.ptr == ptr && self.cached_refs < MAX_CACHED_REFS {
            self.cached_refs += 1;
            true
        } else {
            false
        }
    }
}

impl Drop for CachedStat {
    fn drop(&mut self) {
        let count = std::mem::take(&mut self.cached_refs);
        for _ in 0..count {
            // Safety: each unit in `cached_refs` owns one raw strong reference from
            // `Arc::into_raw`, and `self.stat` keeps `strong_count >= 1` throughout.
            unsafe { drop(Arc::from_raw(self.ptr as *const MemStat)) };
        }
    }
}

/// Detached flush state extracted while briefly borrowing `MemStatBuffer` so
/// `record_memory` and `CachedStat::drop` always run without an active `&mut` borrow.
type FlushWork = (i64, Option<CachedStat>, &'static MemStat);
type UsageWork = (i64, Option<Arc<MemStat>>, &'static MemStat);
pub(crate) struct ParkedPositiveStat {
    usage: i64,
    cached: Option<CachedStat>,
}

enum DeallocSwitch {
    Ready,
    DirectDestroyed,
    DirectUnique,
    Flush(FlushWork),
}

fn run_flush_work<const FALLBACK: bool>(work: FlushWork, alloc: i64) -> Result<(), OutOfLimit> {
    let (memory_usage, cached, global_mem_stat) = work;
    if memory_usage == 0 {
        return Ok(());
    }
    if let Some(cached) = cached {
        return cached.stat.record_memory::<FALLBACK>(memory_usage, alloc);
    }
    global_mem_stat.record_memory::<FALLBACK>(memory_usage, alloc)
}

fn run_usage_work<const FALLBACK: bool>(work: UsageWork, alloc: i64) -> Result<(), OutOfLimit> {
    let (memory_usage, stat, global_mem_stat) = work;
    if memory_usage == 0 {
        return Ok(());
    }
    if let Some(stat) = stat {
        return stat.record_memory::<FALLBACK>(memory_usage, alloc);
    }
    global_mem_stat.record_memory::<FALLBACK>(memory_usage, alloc)
}

pub struct MemStatBuffer {
    cached: Option<CachedStat>,
    pub(crate) memory_usage: i64,
    // Whether to allow unlimited memory. Alloc memory will not panic if it is true.
    pub(crate) unlimited_flag: bool,
    pub(crate) global_mem_stat: &'static MemStat,
    state: BufferState,
}

impl MemStatBuffer {
    const fn new_untracked(global_mem_stat: &'static MemStat) -> MemStatBuffer {
        MemStatBuffer {
            global_mem_stat,
            cached: None,
            memory_usage: 0,
            unlimited_flag: false,
            state: BufferState::Untracked,
        }
    }

    pub const fn empty(global_mem_stat: &'static MemStat) -> MemStatBuffer {
        MemStatBuffer {
            global_mem_stat,
            cached: None,
            memory_usage: 0,
            unlimited_flag: false,
            state: BufferState::Active,
        }
    }

    /// Marks this thread's buffer active once `ThreadTracker` teardown is registered.
    pub(crate) fn activate(&mut self) {
        if self.state == BufferState::Untracked {
            self.state = BufferState::Active;
        }
    }

    #[inline(always)]
    fn current_ptr() -> *mut MemStatBuffer {
        addr_of_mut!(MEM_STAT_BUFFER)
    }

    pub fn current() -> &'static mut MemStatBuffer {
        unsafe { &mut *Self::current_ptr() }
    }

    pub fn set_unlimited_flag(&mut self, flag: bool) -> bool {
        let old = self.unlimited_flag;
        self.unlimited_flag = flag;
        old
    }

    pub fn incr(&mut self, bs: i64) -> i64 {
        self.memory_usage += bs;
        self.memory_usage
    }

    #[inline(always)]
    fn is_cached(&self, mem_stat: &Arc<MemStat>) -> bool {
        let ptr = Arc::as_ptr(mem_stat) as usize;
        self.cached.as_ref().is_some_and(|c| c.ptr == ptr)
    }

    fn take_flush_work(&mut self) -> FlushWork {
        let memory_usage = std::mem::take(&mut self.memory_usage);
        // Detach before recording/dropping so any re-entrant allocation sees an empty buffer.
        let cached = self.cached.take();
        (memory_usage, cached, self.global_mem_stat)
    }

    fn take_usage_work(&mut self) -> Option<UsageWork> {
        let memory_usage = std::mem::take(&mut self.memory_usage);
        if memory_usage == 0 {
            return None;
        }
        // Clone once per MEM_STAT_BUFFER_SIZE so `self` is not borrowed across
        // `record_memory` if it re-enters the allocator.
        let stat = self.cached.as_ref().map(|c| c.stat.clone());
        Some((memory_usage, stat, self.global_mem_stat))
    }

    /// Returns a raw strong reference to `mem_stat` (`Arc::into_raw`), recycling a
    /// thread-local cached reference without atomic contention whenever available.
    #[inline(always)]
    pub fn acquire_raw_ref(&mut self, mem_stat: &Arc<MemStat>) -> usize {
        let ptr = Arc::as_ptr(mem_stat) as usize;
        if let Some(cached) = self.cached.as_mut()
            && let Some(raw) = cached.try_take_raw_ref(ptr)
        {
            return raw;
        }
        Arc::into_raw(mem_stat.clone()) as usize
    }

    #[inline(always)]
    pub fn acquire_raw_ref_current(mem_stat: &Arc<MemStat>) -> usize {
        unsafe { (*Self::current_ptr()).acquire_raw_ref(mem_stat) }
    }

    /// Records deallocation on the current thread's `MemStatBuffer` and takes ownership
    /// of one raw `Arc<MemStat>` reference previously produced by `acquire_raw_ref` /
    /// `Arc::into_raw`.
    ///
    /// On the common same-thread path, caches the reference instead of performing
    /// an atomic `Arc::drop`. Reentrancy-safe: ends its short mutable borrow before any
    /// `record_memory` or `CachedStat::drop` callback runs.
    ///
    /// # Safety
    /// `mem_stat_address` must be a non-null raw pointer produced by `Arc::into_raw`
    /// (or `acquire_raw_ref`) whose strong reference ownership is transferred here.
    #[inline(always)]
    pub unsafe fn dealloc_raw_current(mem_stat_address: usize, memory_usage: i64) {
        unsafe { Self::dealloc_raw_ptr(Self::current_ptr(), mem_stat_address, memory_usage) }
    }

    #[inline(always)]
    unsafe fn dealloc_raw_ptr(buf: *mut MemStatBuffer, mem_stat_address: usize, memory_usage: i64) {
        let fast_work = unsafe {
            let b = &mut *buf;
            if b.state == BufferState::Active
                && let Some(cached) = b.cached.as_mut()
                && cached.try_return_raw_ref(mem_stat_address)
            {
                let delta = -memory_usage;
                if b.incr(delta) <= -MEM_STAT_BUFFER_SIZE {
                    Some(b.take_usage_work())
                } else {
                    return;
                }
            } else {
                None
            }
        };

        if let Some(work) = fast_work {
            if let Some(work) = work {
                let _ = run_usage_work::<false>(work, -memory_usage);
            }
            return;
        }

        let mem_stat = unsafe { Arc::from_raw(mem_stat_address as *const MemStat) };
        Self::dealloc_ptr(buf, &mem_stat, memory_usage);
    }

    /// Publishes pending usage and detaches the cached `MemStat` (draining any
    /// recycled references via `CachedStat::drop`).
    pub fn flush<const FALLBACK: bool>(&mut self, alloc: i64) -> Result<(), OutOfLimit> {
        Self::flush_ptr::<FALLBACK>(self as *mut Self, alloc)
    }

    pub fn flush_current<const FALLBACK: bool>(alloc: i64) -> Result<(), OutOfLimit> {
        Self::flush_ptr::<FALLBACK>(Self::current_ptr(), alloc)
    }

    pub(crate) fn pending_positive_current() -> usize {
        let usage = unsafe { (*Self::current_ptr()).memory_usage };
        usage.max(0) as usize
    }

    /// Parks pending positive buffered usage before an unlimited cache-reclaim scope so flushing
    /// cache deallocations never consumes unvalidated positive query/workload-group allocations.
    pub(crate) fn take_positive_current() -> Option<ParkedPositiveStat> {
        unsafe {
            let b = &mut *Self::current_ptr();
            if b.memory_usage <= 0 {
                return None;
            }
            Some(ParkedPositiveStat {
                usage: std::mem::take(&mut b.memory_usage),
                cached: b.cached.take(),
            })
        }
    }

    pub(crate) fn restore_positive_current(parked: ParkedPositiveStat) {
        Self::flush_and_detach_current();
        unsafe {
            let b = &mut *Self::current_ptr();
            debug_assert!(b.cached.is_none() && b.memory_usage == 0);
            b.memory_usage = parked.usage;
            b.cached = parked.cached;
        }
    }

    fn flush_ptr<const FALLBACK: bool>(
        buf: *mut MemStatBuffer,
        alloc: i64,
    ) -> Result<(), OutOfLimit> {
        let work = unsafe { (*buf).take_flush_work() };
        run_flush_work::<FALLBACK>(work, alloc)
    }

    pub fn alloc(&mut self, mem_stat: &Arc<MemStat>, usage: i64) -> Result<(), AllocError> {
        Self::alloc_ptr(self as *mut Self, mem_stat, usage)
    }

    pub fn alloc_current(mem_stat: &Arc<MemStat>, usage: i64) -> Result<(), AllocError> {
        Self::alloc_ptr(Self::current_ptr(), mem_stat, usage)
    }

    fn alloc_ptr(
        buf: *mut MemStatBuffer,
        mem_stat: &Arc<MemStat>,
        usage: i64,
    ) -> Result<(), AllocError> {
        let (state, unlimited) = unsafe {
            let b = &*buf;
            (b.state, b.unlimited_flag)
        };
        match state {
            BufferState::Destroyed => {
                let used = mem_stat.used.fetch_add(usage, Ordering::Relaxed);
                mem_stat
                    .peak_used
                    .fetch_max(used + usage, Ordering::Relaxed);
                return Ok(());
            }
            BufferState::Untracked => {
                let res = if !std::thread::panicking() && !unlimited {
                    mem_stat.record_memory::<true>(usage, usage)
                } else {
                    mem_stat.record_memory::<false>(usage, 0)
                };
                if let Err(out_of_limit) = res
                    && !std::thread::panicking()
                    && !unlimited
                {
                    let _guard = LimitMemGuard::enter_unlimited();
                    ThreadTracker::replace_error_message(Some(format!("{:?}", out_of_limit)));
                    return Err(AllocError);
                }
                return Ok(());
            }
            BufferState::Active => {}
        }

        loop {
            let pending = unsafe {
                let b = &mut *buf;
                if b.is_cached(mem_stat) {
                    None
                } else if b.state != BufferState::Active {
                    let used = mem_stat.used.fetch_add(usage, Ordering::Relaxed);
                    mem_stat
                        .peak_used
                        .fetch_max(used + usage, Ordering::Relaxed);
                    return Ok(());
                } else if b.cached.is_none() && b.memory_usage == 0 {
                    b.cached = Some(CachedStat::new(mem_stat));
                    None
                } else {
                    Some(b.take_flush_work())
                }
            };

            let Some(work) = pending else {
                break;
            };
            let res = run_flush_work::<false>(work, 0);
            let unlimited = unsafe { (*buf).unlimited_flag };
            if let Err(out_of_limit) = res
                && !std::thread::panicking()
                && !unlimited
            {
                let _guard = LimitMemGuard::enter_unlimited();
                ThreadTracker::replace_error_message(Some(format!("{:?}", out_of_limit)));
                return Err(AllocError);
            }
        }

        let usage_work = unsafe {
            let b = &mut *buf;
            if b.incr(usage) >= MEM_STAT_BUFFER_SIZE {
                let enforce = !std::thread::panicking() && !b.unlimited_flag;
                b.take_usage_work().map(|work| (work, enforce))
            } else {
                None
            }
        };

        if let Some((work, enforce)) = usage_work {
            if enforce {
                if let Err(out_of_limit) = run_usage_work::<true>(work, usage) {
                    let _guard = LimitMemGuard::enter_unlimited();
                    ThreadTracker::replace_error_message(Some(format!("{:?}", out_of_limit)));
                    return Err(AllocError);
                }
            } else {
                let _ = run_usage_work::<false>(work, 0);
            }
        }

        Ok(())
    }

    pub fn force_alloc(&mut self, mem_stat: &Arc<MemStat>, memory_usage: i64) {
        Self::force_alloc_ptr(self as *mut Self, mem_stat, memory_usage);
    }

    pub fn force_alloc_current(mem_stat: &Arc<MemStat>, memory_usage: i64) {
        Self::force_alloc_ptr(Self::current_ptr(), mem_stat, memory_usage);
    }

    fn force_alloc_ptr(buf: *mut MemStatBuffer, mem_stat: &Arc<MemStat>, memory_usage: i64) {
        match unsafe { (*buf).state } {
            BufferState::Destroyed => {
                let used = mem_stat.used.fetch_add(memory_usage, Ordering::Relaxed);
                mem_stat
                    .peak_used
                    .fetch_max(used + memory_usage, Ordering::Relaxed);
                return;
            }
            BufferState::Untracked => {
                let _ = mem_stat.record_memory::<false>(memory_usage, memory_usage);
                return;
            }
            BufferState::Active => {}
        }

        loop {
            let pending = unsafe {
                let b = &mut *buf;
                if b.is_cached(mem_stat) {
                    None
                } else if b.state != BufferState::Active {
                    let used = mem_stat.used.fetch_add(memory_usage, Ordering::Relaxed);
                    mem_stat
                        .peak_used
                        .fetch_max(used + memory_usage, Ordering::Relaxed);
                    return;
                } else if b.cached.is_none() && b.memory_usage == 0 {
                    b.cached = Some(CachedStat::new(mem_stat));
                    None
                } else {
                    Some(b.take_flush_work())
                }
            };

            let Some(work) = pending else {
                break;
            };
            let _ = run_flush_work::<false>(work, 0);
        }

        let usage_work = unsafe {
            let b = &mut *buf;
            if b.incr(memory_usage) >= MEM_STAT_BUFFER_SIZE {
                b.take_usage_work()
            } else {
                None
            }
        };

        if let Some(work) = usage_work {
            let _ = run_usage_work::<false>(work, memory_usage);
        }
    }

    pub fn dealloc(&mut self, mem_stat: &Arc<MemStat>, memory_usage: i64) {
        Self::dealloc_ptr(self as *mut Self, mem_stat, memory_usage);
    }

    pub fn dealloc_current(mem_stat: &Arc<MemStat>, memory_usage: i64) {
        Self::dealloc_ptr(Self::current_ptr(), mem_stat, memory_usage);
    }

    fn dealloc_ptr(buf: *mut MemStatBuffer, mem_stat: &Arc<MemStat>, memory_usage: i64) {
        let memory_usage = -memory_usage;

        match unsafe { (*buf).state } {
            BufferState::Destroyed => {
                mem_stat.used.fetch_add(memory_usage, Ordering::Relaxed);
                return;
            }
            BufferState::Untracked => {
                let _ = mem_stat.record_memory::<false>(memory_usage, memory_usage);
                return;
            }
            BufferState::Active => {}
        }

        debug_assert_eq!(
            Arc::weak_count(mem_stat),
            0,
            "mem stat address {}",
            Arc::as_ptr(mem_stat) as usize
        );

        loop {
            let step = unsafe {
                let b = &mut *buf;
                if b.is_cached(mem_stat) {
                    DeallocSwitch::Ready
                } else if b.state != BufferState::Active {
                    DeallocSwitch::DirectDestroyed
                } else if Arc::strong_count(mem_stat) == 1 {
                    DeallocSwitch::DirectUnique
                } else if b.cached.is_none() && b.memory_usage == 0 {
                    b.cached = Some(CachedStat::new(mem_stat));
                    DeallocSwitch::Ready
                } else {
                    DeallocSwitch::Flush(b.take_flush_work())
                }
            };

            match step {
                DeallocSwitch::Ready => break,
                DeallocSwitch::DirectDestroyed => {
                    mem_stat.used.fetch_add(memory_usage, Ordering::Relaxed);
                    return;
                }
                DeallocSwitch::DirectUnique => {
                    let _ = mem_stat.record_memory::<false>(memory_usage, memory_usage);
                    return;
                }
                DeallocSwitch::Flush(work) => {
                    let _ = run_flush_work::<false>(work, 0);
                }
            }
        }

        let usage_work = unsafe {
            let b = &mut *buf;
            if b.incr(memory_usage) <= -MEM_STAT_BUFFER_SIZE {
                b.take_usage_work()
            } else {
                None
            }
        };

        if let Some(work) = usage_work {
            let _ = run_usage_work::<false>(work, memory_usage);
        }

        // NOTE: De-allocation does not panic
        // even when it's possible exceeding the limit
        // due to other threads sharing the same MemStat may have allocated a lot of memory.
    }

    /// Publish pending accounting and release the cached owner, even when allocations
    /// and frees cancelled out. Unlike `mark_destroyed`, the buffer remains reusable.
    #[cfg(test)]
    pub(crate) fn flush_and_detach(&mut self) {
        Self::flush_and_detach_ptr(self as *mut Self);
    }

    pub(crate) fn flush_and_detach_current() {
        Self::flush_and_detach_ptr(Self::current_ptr());
    }

    fn flush_and_detach_ptr(buf: *mut MemStatBuffer) {
        loop {
            let work = unsafe {
                let b = &mut *buf;
                if b.cached.is_none() && b.memory_usage == 0 {
                    break;
                }
                b.take_flush_work()
            };
            let _ = run_flush_work::<false>(work, 0);
        }
    }

    pub fn mark_destroyed(&mut self) {
        Self::mark_destroyed_ptr(self as *mut Self);
    }

    pub fn mark_destroyed_current() {
        Self::mark_destroyed_ptr(Self::current_ptr());
    }

    fn mark_destroyed_ptr(buf: *mut MemStatBuffer) {
        let _guard = LimitMemGuard::enter_unlimited();

        let work = unsafe {
            let b = &mut *buf;
            b.state = BufferState::Destroyed;
            b.take_flush_work()
        };
        let _ = run_flush_work::<false>(work, 0);
    }
}

#[cfg(test)]
pub struct MockGuard {
    _mem_stat: Arc<MemStat>,
    old_mem_stat_buffer: MemStatBuffer,
}

#[cfg(test)]
impl MockGuard {
    pub fn flush(&mut self) -> Result<(), OutOfLimit> {
        MemStatBuffer::flush_current::<false>(0)
    }
}

#[cfg(test)]
impl Drop for MockGuard {
    fn drop(&mut self) {
        let _ = self.flush();
        std::mem::swap(MemStatBuffer::current(), &mut self.old_mem_stat_buffer);
    }
}

#[cfg(test)]
impl MemStatBuffer {
    pub fn mock(mem_stat: Arc<MemStat>) -> MockGuard {
        let mut mem_stat_buffer =
            Self::empty(unsafe { std::mem::transmute::<&_, &'static _>(mem_stat.as_ref()) });
        std::mem::swap(MemStatBuffer::current(), &mut mem_stat_buffer);

        MockGuard {
            _mem_stat: mem_stat,
            old_mem_stat_buffer: mem_stat_buffer,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::alloc::AllocError;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use crate::runtime::GLOBAL_QUERIES_MANAGER;
    use crate::runtime::GlobalStatBuffer;
    use crate::runtime::MemStat;
    use crate::runtime::memory::mem_stat::ParentMemStat;
    use crate::runtime::memory::stat_buffer_global::MEM_STAT_BUFFER_SIZE;
    use crate::runtime::memory::stat_buffer_mem_stat::MAX_CACHED_REFS;
    use crate::runtime::memory::stat_buffer_mem_stat::MemStatBuffer;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_alloc_with_same_allocator() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);

        let mem_stat = MemStat::create_child(
            Some(String::from("test")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );
        buffer.alloc(&mem_stat, 1)?;
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 0);

        buffer.alloc(&mem_stat, MEM_STAT_BUFFER_SIZE - 2)?;
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 0);

        buffer.alloc(&mem_stat, 1)?;
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), MEM_STAT_BUFFER_SIZE);
        assert_eq!(
            TEST_GLOBAL.used.load(Ordering::Relaxed),
            MEM_STAT_BUFFER_SIZE
        );

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_alloc_with_diff_allocator() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);

        let mem_stat_1 = MemStat::create_child(
            Some(String::from("test")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );
        let mem_stat_2 = MemStat::create_child(
            Some(String::from("test")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );
        buffer.alloc(&mem_stat_1, 1)?;
        assert_eq!(mem_stat_1.used.load(Ordering::Relaxed), 0);
        assert_eq!(mem_stat_2.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 0);
        buffer.alloc(&mem_stat_2, 1)?;
        assert_eq!(mem_stat_1.used.load(Ordering::Relaxed), 1);
        assert_eq!(mem_stat_2.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 1);

        buffer.alloc(&mem_stat_1, 1)?;
        assert_eq!(mem_stat_1.used.load(Ordering::Relaxed), 1);
        assert_eq!(mem_stat_2.used.load(Ordering::Relaxed), 1);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 2);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_dealloc_with_same_allocator() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);

        let mem_stat = MemStat::create_child(
            Some(String::from("test")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );
        let _shared = mem_stat.clone();

        buffer.dealloc(&mem_stat, 1);
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 0);

        buffer.dealloc(&mem_stat, MEM_STAT_BUFFER_SIZE - 2);
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 0);

        buffer.dealloc(&mem_stat, 1);
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), -MEM_STAT_BUFFER_SIZE);
        assert_eq!(
            TEST_GLOBAL.used.load(Ordering::Relaxed),
            -MEM_STAT_BUFFER_SIZE
        );

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_dealloc_with_diff_allocator() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);

        let mem_stat_1 = MemStat::create_child(
            Some(String::from("test")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );
        let mem_stat_2 = MemStat::create_child(
            Some(String::from("test")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );
        let _shared = (mem_stat_1.clone(), mem_stat_2.clone());

        buffer.dealloc(&mem_stat_1, 1);
        assert_eq!(mem_stat_1.used.load(Ordering::Relaxed), 0);
        assert_eq!(mem_stat_2.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 0);
        buffer.dealloc(&mem_stat_2, 1);
        assert_eq!(mem_stat_1.used.load(Ordering::Relaxed), -1);
        assert_eq!(mem_stat_2.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), -1);

        buffer.dealloc(&mem_stat_1, 1);
        assert_eq!(mem_stat_1.used.load(Ordering::Relaxed), -1);
        assert_eq!(mem_stat_2.used.load(Ordering::Relaxed), -1);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), -2);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_dealloc_with_unique_allocator() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);

        let mem_stat = MemStat::create_child(
            Some(String::from("test")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );

        buffer.dealloc(&mem_stat, 1);
        let _ = GlobalStatBuffer::current().flush::<false>(0);
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), -1);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), -1);

        buffer.dealloc(&mem_stat, MEM_STAT_BUFFER_SIZE - 2);
        assert_eq!(
            mem_stat.used.load(Ordering::Relaxed),
            -(MEM_STAT_BUFFER_SIZE - 1)
        );
        assert_eq!(
            TEST_GLOBAL.used.load(Ordering::Relaxed),
            -(MEM_STAT_BUFFER_SIZE - 1)
        );

        buffer.dealloc(&mem_stat, 1);
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), -MEM_STAT_BUFFER_SIZE);
        assert_eq!(
            TEST_GLOBAL.used.load(Ordering::Relaxed),
            -MEM_STAT_BUFFER_SIZE
        );

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_cached_refs_recycle_and_drain() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);
        let mem_stat = MemStat::create_child(
            Some(String::from("test")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );

        assert_eq!(Arc::strong_count(&mem_stat), 1);

        // First allocation caches `mem_stat` (+1) and takes one raw ref (+1) => 3.
        buffer.alloc(&mem_stat, 1024)?;
        let raw1 = buffer.acquire_raw_ref(&mem_stat);
        assert_eq!(Arc::strong_count(&mem_stat), 3);

        // Same-thread raw dealloc recycles the ref without dropping Arc.
        unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, raw1, 1024) };
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 1);
        assert_eq!(Arc::strong_count(&mem_stat), 3);

        // Next acquire_raw_ref reuses the cached ref without increasing strong_count.
        buffer.alloc(&mem_stat, 1024)?;
        let raw2 = buffer.acquire_raw_ref(&mem_stat);
        assert_eq!(raw1, raw2);
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 0);
        assert_eq!(Arc::strong_count(&mem_stat), 3);

        // Recycle again, then flush_and_detach releases both cached ref and owner.
        unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, raw2, 1024) };
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 1);
        buffer.flush_and_detach();
        assert!(buffer.cached.is_none());
        assert_eq!(Arc::strong_count(&mem_stat), 1);
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 0);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_cached_refs_cap_overflow() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);
        let mem_stat = MemStat::create_child(
            Some(String::from("cap")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );

        let total = MAX_CACHED_REFS + 100;
        let mut raws = Vec::with_capacity(total);
        for _ in 0..total {
            buffer.alloc(&mem_stat, 512)?;
            raws.push(buffer.acquire_raw_ref(&mem_stat));
        }
        assert_eq!(Arc::strong_count(&mem_stat), 2 + total);

        for raw in raws {
            unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, raw, 512) };
        }
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, MAX_CACHED_REFS);
        assert_eq!(Arc::strong_count(&mem_stat), 2 + MAX_CACHED_REFS);

        buffer.flush_and_detach();
        assert_eq!(Arc::strong_count(&mem_stat), 1);
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 0);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_cached_refs_drained_on_stat_switch() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);
        let stat_a = MemStat::create_child(
            Some(String::from("a")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );
        let stat_b = MemStat::create_child(
            Some(String::from("b")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );

        buffer.alloc(&stat_a, 2048)?;
        let raw_a1 = buffer.acquire_raw_ref(&stat_a);
        buffer.alloc(&stat_a, 1024)?;
        let raw_a2 = buffer.acquire_raw_ref(&stat_a);
        unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, raw_a1, 2048) };
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 1);

        // Switching to stat_b must drain stat_a's cached refs and flush its remaining 1024B.
        buffer.alloc(&stat_b, 512)?;
        let raw_b = buffer.acquire_raw_ref(&stat_b);
        assert_eq!(stat_a.used.load(Ordering::Relaxed), 1024);
        // Only caller + live raw_a2 remain on stat_a.
        assert_eq!(Arc::strong_count(&stat_a), 2);

        // Freeing raw_a2 switches back to stat_a, flushing stat_b's 512B.
        unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, raw_a2, 1024) };
        assert_eq!(stat_b.used.load(Ordering::Relaxed), 512);
        unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, raw_b, 512) };

        buffer.flush_and_detach();
        assert_eq!(stat_a.used.load(Ordering::Relaxed), 0);
        assert_eq!(stat_b.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 0);
        assert_eq!(Arc::strong_count(&stat_a), 1);
        assert_eq!(Arc::strong_count(&stat_b), 1);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_threshold_flush_preserves_cached_refs() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);
        let mem_stat = MemStat::create_child(
            Some(String::from("threshold")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );

        // Seed 2 cached refs.
        buffer.alloc(&mem_stat, 1024)?;
        let r1 = buffer.acquire_raw_ref(&mem_stat);
        buffer.alloc(&mem_stat, 1024)?;
        let r2 = buffer.acquire_raw_ref(&mem_stat);
        unsafe {
            MemStatBuffer::dealloc_raw_ptr(&mut buffer, r1, 1024);
            MemStatBuffer::dealloc_raw_ptr(&mut buffer, r2, 1024);
        }
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 2);

        // Crossing +MEM_STAT_BUFFER_SIZE flushes usage while keeping cached_refs intact.
        buffer.alloc(&mem_stat, MEM_STAT_BUFFER_SIZE)?;
        let big = buffer.acquire_raw_ref(&mem_stat);
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), MEM_STAT_BUFFER_SIZE);
        assert_eq!(
            TEST_GLOBAL.used.load(Ordering::Relaxed),
            MEM_STAT_BUFFER_SIZE
        );
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 1);

        // Crossing -MEM_STAT_BUFFER_SIZE flushes negative delta while keeping cached_refs intact.
        unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, big, MEM_STAT_BUFFER_SIZE) };
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 0);
        assert_eq!(TEST_GLOBAL.used.load(Ordering::Relaxed), 0);
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 2);

        buffer.flush_and_detach();
        assert_eq!(Arc::strong_count(&mem_stat), 1);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_mark_destroyed_and_drop_drain_cached_refs() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mem_stat = MemStat::create_child(
            Some(String::from("drop")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );

        // Dropping MemStatBuffer directly must drain cached refs via CachedStat::drop.
        {
            let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);
            buffer.alloc(&mem_stat, 1024)?;
            let raw = buffer.acquire_raw_ref(&mem_stat);
            unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, raw, 1024) };
            assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 1);
            assert_eq!(Arc::strong_count(&mem_stat), 3);
        }
        assert_eq!(Arc::strong_count(&mem_stat), 1);

        // mark_destroyed flushes usage, drains refs, and bypasses cache afterwards.
        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);
        buffer.alloc(&mem_stat, 1024)?;
        let raw = buffer.acquire_raw_ref(&mem_stat);
        buffer.alloc(&mem_stat, 512)?;
        let raw_live = buffer.acquire_raw_ref(&mem_stat);
        unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, raw, 1024) };
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 1);

        buffer.mark_destroyed();
        assert!(buffer.cached.is_none());
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 512);
        // Only caller + raw_live remain.
        assert_eq!(Arc::strong_count(&mem_stat), 2);

        unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, raw_live, 512) };
        assert!(buffer.cached.is_none());
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 0);
        assert_eq!(Arc::strong_count(&mem_stat), 1);

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_oom_limit_does_not_leak_cached_refs() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);
        let mem_stat = MemStat::create_child(
            Some(String::from("oom")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );
        // `set_limit` clamps to MINIMUM_MEMORY_LIMIT (256 MiB).
        mem_stat.set_limit(1, false);
        let limit = mem_stat.get_limit();
        assert!(limit > 0);

        // Seed 1 cached ref.
        buffer.alloc(&mem_stat, 1024)?;
        let raw = buffer.acquire_raw_ref(&mem_stat);
        unsafe { MemStatBuffer::dealloc_raw_ptr(&mut buffer, raw, 1024) };
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 1);

        // Exceeding the limit must fail without leaking cached refs.
        assert!(
            buffer
                .alloc(&mem_stat, limit + MEM_STAT_BUFFER_SIZE)
                .is_err()
        );
        assert_eq!(buffer.cached.as_ref().unwrap().cached_refs, 1);

        buffer.flush_and_detach();
        assert!(buffer.cached.is_none());
        assert_eq!(Arc::strong_count(&mem_stat), 1);

        Ok(())
    }

    #[test]
    #[allow(clippy::disallowed_methods)]
    fn test_dealloc_only_plain_thread_does_not_retain_mem_stat() {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mem_stat = MemStat::create_child(
            Some(String::from("plain_dealloc_thread")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );
        // Simulate tracked allocations totaling > MEM_STAT_BUFFER_SIZE (4 MiB) handed off
        // to a plain OS thread that never initializes `ThreadTracker` and never calls `flush`.
        let chunks = 6usize;
        let chunk_size = 1024 * 1024i64;
        mem_stat
            .used
            .fetch_add(chunks as i64 * chunk_size, Ordering::Relaxed);
        let raws: Vec<usize> = (0..chunks)
            .map(|_| Arc::into_raw(mem_stat.clone()) as usize)
            .collect();
        assert_eq!(Arc::strong_count(&mem_stat), 1 + chunks);

        std::thread::spawn(move || {
            for raw in raws {
                unsafe { MemStatBuffer::dealloc_raw_current(raw, chunk_size) };
            }
            // Intentionally exit without calling `flush()` or `ThreadTracker`.
        })
        .join()
        .unwrap();

        assert_eq!(Arc::strong_count(&mem_stat), 1);
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_reentrant_flush_preserves_other_tracker_delta_on_switch() -> Result<(), AllocError> {
        use std::sync::Mutex;
        use std::sync::atomic::AtomicBool;

        use crate::runtime::memory::memory_manager::QueriesMemoryManager;

        static TEST_MANAGER: QueriesMemoryManager = QueriesMemoryManager::create();
        static TEST_GLOBAL: MemStat = MemStat::global(&TEST_MANAGER);

        const LIMIT: i64 = 256 * 1024 * 1024;
        TEST_GLOBAL.set_limit(LIMIT, false);

        let make_stat = |name: &str| {
            let mut stat = MemStat::create_child(
                Some(String::from(name)),
                0,
                ParentMemStat::StaticRef(&TEST_GLOBAL),
            );
            Arc::get_mut(&mut stat).unwrap().queries_memory_manager = &TEST_MANAGER;
            stat
        };

        let stat_a = make_stat("reentrant_a");
        let stat_b = make_stat("reentrant_b");
        let stat_c = make_stat("reentrant_c");

        let c_total = MEM_STAT_BUFFER_SIZE + 1024;
        stat_c.used.store(c_total, Ordering::Relaxed);
        TEST_GLOBAL.used.store(LIMIT, Ordering::Relaxed);
        TEST_MANAGER.request_exceeded_memory(&stat_c, Some(&String::from("reentrant_c")));

        let raw_c_big = Arc::into_raw(stat_c.clone()) as usize;
        let raw_c_small = Arc::into_raw(stat_c.clone()) as usize;
        let pending_frees = Mutex::new(Some((raw_c_big, raw_c_small)));
        let gc_ran = Arc::new(AtomicBool::new(false));
        let gc_ran_cb = gc_ran.clone();

        TEST_MANAGER.set_gc_handle(move |_, _| {
            if let Some((big, small)) = pending_frees.lock().unwrap().take() {
                gc_ran_cb.store(true, Ordering::Relaxed);
                // Free 4 MiB (flushes C via `flush_usage` and keeps C cached) followed by
                // 1 KiB (buffered on C via `dealloc_raw` fast path).
                unsafe {
                    MemStatBuffer::dealloc_raw_current(big, MEM_STAT_BUFFER_SIZE);
                    MemStatBuffer::dealloc_raw_current(small, 1024);
                }
            }
            false
        });

        let _mock = MemStatBuffer::mock(Arc::new(MemStat::global(&TEST_MANAGER)));

        // Buffer 1 KiB on A (below threshold, not yet flushed).
        MemStatBuffer::alloc_current(&stat_a, 1024)?;
        assert_eq!(stat_a.used.load(Ordering::Relaxed), 0);

        // Switching A -> B flushes A (+1 KiB -> exceeds LIMIT -> triggers GC freeing C's
        // 4 MiB + 1 KiB). C's buffered -1 KiB must be settled to C before installing B.
        MemStatBuffer::alloc_current(&stat_b, 2048)?;
        MemStatBuffer::flush_and_detach_current();

        assert!(gc_ran.load(Ordering::Relaxed));
        assert_eq!(stat_a.used.load(Ordering::Relaxed), 1024);
        assert_eq!(stat_b.used.load(Ordering::Relaxed), 2048);
        assert_eq!(stat_c.used.load(Ordering::Relaxed), 0);
        assert_eq!(Arc::strong_count(&stat_a), 1);
        assert_eq!(Arc::strong_count(&stat_b), 1);
        assert_eq!(Arc::strong_count(&stat_c), 1);

        Ok(())
    }
}
