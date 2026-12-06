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
static mut MEM_STAT_BUFFER: MemStatBuffer = MemStatBuffer::empty(&GLOBAL_MEM_STAT);

/// Upper bound on thread-local cached `Arc<MemStat>` strong references per thread.
///
/// Recycled from same-thread `dealloc_raw` calls and handed back to `acquire_raw_ref`
/// without touching the shared `Arc<MemStat>` atomic reference count.
const MAX_BORROWED_REFS: usize = 4096;

pub struct MemStatBuffer {
    pub(crate) cur_mem_stat_id: usize,
    pub(crate) cur_mem_stat_ptr: usize,
    pub(crate) cur_mem_stat: Option<Arc<MemStat>>,
    pub(crate) borrowed_refs: usize,
    pub(crate) memory_usage: i64,
    // Whether to allow unlimited memory. Alloc memory will not panic if it is true.
    pub(crate) unlimited_flag: bool,
    pub(crate) global_mem_stat: &'static MemStat,
    destroyed_thread_local_macro: bool,
}

impl Drop for MemStatBuffer {
    fn drop(&mut self) {
        self.drain_borrowed_refs();
    }
}

impl MemStatBuffer {
    pub const fn empty(global_mem_stat: &'static MemStat) -> MemStatBuffer {
        MemStatBuffer {
            global_mem_stat,
            cur_mem_stat_id: 0,
            cur_mem_stat_ptr: 0,
            cur_mem_stat: None,
            borrowed_refs: 0,
            memory_usage: 0,
            unlimited_flag: false,
            destroyed_thread_local_macro: false,
        }
    }

    pub fn current() -> &'static mut MemStatBuffer {
        unsafe { &mut *addr_of_mut!(MEM_STAT_BUFFER) }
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

    #[inline(never)]
    fn drain_borrowed_refs(&mut self) {
        let count = std::mem::take(&mut self.borrowed_refs);
        if count > 0 {
            let ptr = self.cur_mem_stat_ptr as *const MemStat;
            // Safety: `self.cur_mem_stat` still holds a strong reference while draining,
            // so none of these drops can reach strong_count == 0 or trigger `MemStat::drop`.
            for _ in 0..count {
                unsafe { drop(Arc::from_raw(ptr)) };
            }
        }
    }

    /// Flushes accumulated `memory_usage` to the current `MemStat` while keeping
    /// `cur_mem_stat` and `borrowed_refs` cached on this thread.
    fn flush_current_usage<const FALLBACK: bool>(&mut self, alloc: i64) -> Result<(), OutOfLimit> {
        let memory_usage = std::mem::take(&mut self.memory_usage);

        if memory_usage == 0 {
            return Ok(());
        }

        if let Some(mem_stat) = self.cur_mem_stat.as_ref() {
            // Clone once per MEM_STAT_BUFFER_SIZE so `record_memory` is re-entrancy safe.
            let mem_stat = mem_stat.clone();
            return mem_stat.record_memory::<FALLBACK>(memory_usage, alloc);
        }

        self.global_mem_stat
            .record_memory::<FALLBACK>(memory_usage, alloc)
    }

    /// Returns a raw strong reference to `mem_stat` (`Arc::into_raw`), recycling a
    /// thread-local cached reference without atomic contention whenever available.
    #[inline(always)]
    pub fn acquire_raw_ref(&mut self, mem_stat: &Arc<MemStat>) -> usize {
        let ptr = Arc::as_ptr(mem_stat) as usize;
        if self.borrowed_refs > 0 && ptr == self.cur_mem_stat_ptr {
            self.borrowed_refs -= 1;
            return ptr;
        }
        Arc::into_raw(mem_stat.clone()) as usize
    }

    /// Records deallocation and takes ownership of one raw `Arc<MemStat>` reference
    /// previously obtained from `acquire_raw_ref` / `Arc::into_raw`.
    ///
    /// On the common same-thread path, caches the reference in `borrowed_refs` instead
    /// of performing an atomic `Arc::drop`.
    ///
    /// # Safety
    /// `mem_stat_address` must be a non-null raw pointer produced by `Arc::into_raw`
    /// (or `acquire_raw_ref`) whose strong reference ownership is transferred here.
    #[inline(always)]
    pub unsafe fn dealloc_raw(&mut self, mem_stat_address: usize, memory_usage: i64) {
        if !self.destroyed_thread_local_macro
            && mem_stat_address == self.cur_mem_stat_ptr
            && self.borrowed_refs < MAX_BORROWED_REFS
        {
            self.borrowed_refs += 1;
            let delta = -memory_usage;
            if self.incr(delta) <= -MEM_STAT_BUFFER_SIZE {
                let _ = self.flush_current_usage::<false>(delta);
            }
            return;
        }

        let mem_stat = unsafe { Arc::from_raw(mem_stat_address as *const MemStat) };
        self.dealloc(&mem_stat, memory_usage);
    }

    pub fn flush<const FALLBACK: bool>(&mut self, alloc: i64) -> Result<(), OutOfLimit> {
        self.drain_borrowed_refs();
        let memory_usage = std::mem::take(&mut self.memory_usage);

        self.cur_mem_stat_id = 0;
        self.cur_mem_stat_ptr = 0;
        let cur_mem_stat = self.cur_mem_stat.take();

        if memory_usage == 0 {
            return Ok(());
        }

        if let Some(mem_stat) = cur_mem_stat {
            return mem_stat.record_memory::<FALLBACK>(memory_usage, alloc);
        }

        self.global_mem_stat
            .record_memory::<FALLBACK>(memory_usage, alloc)
    }

    pub fn alloc(&mut self, mem_stat: &Arc<MemStat>, usage: i64) -> Result<(), AllocError> {
        if self.destroyed_thread_local_macro {
            let used = mem_stat.used.fetch_add(usage, Ordering::Relaxed);
            mem_stat
                .peak_used
                .fetch_max(used + usage, Ordering::Relaxed);
            return Ok(());
        }

        if mem_stat.id != self.cur_mem_stat_id {
            if let Err(out_of_limit) = self.flush::<false>(0)
                && !std::thread::panicking()
                && !self.unlimited_flag
            {
                let _guard = LimitMemGuard::enter_unlimited();
                ThreadTracker::replace_error_message(Some(format!("{:?}", out_of_limit)));
                return Err(AllocError);
            }

            self.cur_mem_stat_ptr = Arc::as_ptr(mem_stat) as usize;
            self.cur_mem_stat = Some(mem_stat.clone());
            self.cur_mem_stat_id = mem_stat.id;
        }

        if self.incr(usage) >= MEM_STAT_BUFFER_SIZE {
            let alloc = usage;
            match !std::thread::panicking() && !self.unlimited_flag {
                true => {
                    if let Err(out_of_limit) = self.flush_current_usage::<true>(alloc) {
                        let _guard = LimitMemGuard::enter_unlimited();
                        ThreadTracker::replace_error_message(Some(format!("{:?}", out_of_limit)));
                        return Err(AllocError);
                    }
                }
                false => {
                    let _ = self.flush_current_usage::<false>(0);
                }
            };
        }

        Ok(())
    }

    pub fn force_alloc(&mut self, mem_stat: &Arc<MemStat>, memory_usage: i64) {
        if self.destroyed_thread_local_macro {
            let used = mem_stat.used.fetch_add(memory_usage, Ordering::Relaxed);
            mem_stat
                .peak_used
                .fetch_max(used + memory_usage, Ordering::Relaxed);
            return;
        }

        if mem_stat.id != self.cur_mem_stat_id {
            let _ = self.flush::<false>(0);

            self.cur_mem_stat_ptr = Arc::as_ptr(mem_stat) as usize;
            self.cur_mem_stat = Some(mem_stat.clone());
            self.cur_mem_stat_id = mem_stat.id;
        }

        if self.incr(memory_usage) >= MEM_STAT_BUFFER_SIZE {
            let alloc = memory_usage;
            let _ = self.flush_current_usage::<false>(alloc);
        }
    }

    pub fn dealloc(&mut self, mem_stat: &Arc<MemStat>, memory_usage: i64) {
        let memory_usage = -memory_usage;

        if self.destroyed_thread_local_macro {
            mem_stat.used.fetch_add(memory_usage, Ordering::Relaxed);
            return;
        }

        debug_assert_eq!(
            Arc::weak_count(mem_stat),
            0,
            "mem stat address {}",
            Arc::as_ptr(mem_stat) as usize
        );

        if mem_stat.id != self.cur_mem_stat_id {
            if Arc::strong_count(mem_stat) == 1 {
                let _ = mem_stat.record_memory::<false>(memory_usage, memory_usage);
                return;
            }

            let _ = self.flush::<false>(0);

            self.cur_mem_stat_ptr = Arc::as_ptr(mem_stat) as usize;
            self.cur_mem_stat = Some(mem_stat.clone());
            self.cur_mem_stat_id = mem_stat.id;
        }

        if self.incr(memory_usage) <= -MEM_STAT_BUFFER_SIZE {
            let alloc = memory_usage;
            let _ = self.flush_current_usage::<false>(alloc);
        } else if Arc::strong_count(mem_stat) == 1 {
            let alloc = memory_usage;
            let _ = self.flush::<false>(alloc);
        }

        // NOTE: De-allocation does not panic
        // even when it's possible exceeding the limit
        // due to other threads sharing the same MemStat may have allocated a lot of memory.
    }

    /// Publish pending accounting and release the cached owner, even when allocations
    /// and frees cancelled out. Unlike `mark_destroyed`, the buffer remains reusable.
    pub(crate) fn flush_and_detach(&mut self) {
        let _ = self.flush::<false>(0);
    }

    pub fn mark_destroyed(&mut self) {
        let _guard = LimitMemGuard::enter_unlimited();

        self.destroyed_thread_local_macro = true;
        let _ = self.flush::<false>(0);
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
        MemStatBuffer::current().flush::<false>(0)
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
    use std::sync::atomic::Ordering;

    use crate::runtime::GLOBAL_QUERIES_MANAGER;
    use crate::runtime::GlobalStatBuffer;
    use crate::runtime::MemStat;
    use crate::runtime::memory::mem_stat::ParentMemStat;
    use crate::runtime::memory::stat_buffer_global::MEM_STAT_BUFFER_SIZE;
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
    async fn test_borrowed_refs_recycle_and_drain() -> Result<(), AllocError> {
        static TEST_GLOBAL: MemStat = MemStat::global(&GLOBAL_QUERIES_MANAGER);

        let mut buffer = MemStatBuffer::empty(&TEST_GLOBAL);
        let mem_stat = MemStat::create_child(
            Some(String::from("test")),
            0,
            ParentMemStat::StaticRef(&TEST_GLOBAL),
        );

        assert_eq!(std::sync::Arc::strong_count(&mem_stat), 1);

        // First allocation caches `cur_mem_stat` (+1) and takes one raw ref (+1) => 3.
        buffer.alloc(&mem_stat, 1024)?;
        let raw1 = buffer.acquire_raw_ref(&mem_stat);
        assert_eq!(std::sync::Arc::strong_count(&mem_stat), 3);

        // Same-thread dealloc_raw recycles the ref into `borrowed_refs` without dropping Arc.
        unsafe { buffer.dealloc_raw(raw1, 1024) };
        assert_eq!(buffer.borrowed_refs, 1);
        assert_eq!(std::sync::Arc::strong_count(&mem_stat), 3);

        // Next acquire_raw_ref reuses the cached ref without increasing strong_count.
        buffer.alloc(&mem_stat, 1024)?;
        let raw2 = buffer.acquire_raw_ref(&mem_stat);
        assert_eq!(raw1, raw2);
        assert_eq!(buffer.borrowed_refs, 0);
        assert_eq!(std::sync::Arc::strong_count(&mem_stat), 3);

        // Recycle again, then flush_and_detach must release both cached ref and `cur_mem_stat`.
        unsafe { buffer.dealloc_raw(raw2, 1024) };
        assert_eq!(buffer.borrowed_refs, 1);
        buffer.flush_and_detach();
        assert_eq!(buffer.borrowed_refs, 0);
        assert_eq!(std::sync::Arc::strong_count(&mem_stat), 1);
        assert_eq!(mem_stat.used.load(Ordering::Relaxed), 0);

        Ok(())
    }
}
