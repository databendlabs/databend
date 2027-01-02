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

//! Two-phase radix-partitioned lock-free hash table build.
//!
//! For large hash tables (`>= PARTITION_BUILD_MIN_ROWS`), direct concurrent `LOCK CMPXCHG`
//! inserts across a 16 MiB–1 GiB bucket array suffer severe cross-core cache-line bouncing and
//! L2 DTLB thrashing. Instead:
//!
//! 1. **Phase 1 (chunk scatter)**: each worker fills its chunk's contiguous arena entries
//!    (with `next = 0`), computes hashes once, and performs an L1/L2-resident radix scatter of
//!    compact 8-byte `(bucket_and_tag, row_index)` items into `P` (`64..=256`) contiguous
//!    bucket partitions.
//! 2. **Phase 2 (partition fill)**: once all chunks are staged, workers steal partitions
//!    `0..P` via a single `AtomicUsize` counter and populate their disjoint slice of the bucket
//!    array with plain non-atomic loads/stores, zero cross-core contention, and <= 4 MiB per
//!    partition (fitting within L3 and L2 DTLB). Empty buckets (~75–85% of inserts) never touch
//!    `entry.next` in DRAM because Phase 1 already zero-initialized it.

use std::intrinsics::prefetch_write_data;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_hashtable::RowPtr;

use super::probe::PREFETCH_DISTANCE;
use super::probe::TAG_HASH_BITS;
use super::probe::TAG_HASH_MASK;
use super::probe::TAG_MASK;
use super::probe::combine_header;
use super::probe::remove_header_tag;
use super::probe::tag_from_bits;

/// Minimum build row count to switch from direct atomic insertion to two-phase partitioned build.
/// At 256K rows, `capacity >= 512K` buckets (`>= 4 MiB`), exceeding per-core L2 cache.
pub(crate) const PARTITION_BUILD_MIN_ROWS: usize = 262_144;

const MIN_PARTITIONS: usize = 64;
const MAX_PARTITIONS: usize = 256;
/// Target <= 4 MiB (512K `u64` buckets = 1024 4 KiB pages) per partition so each partition
/// stays resident in L2 DTLB and L3 cache.
const TARGET_BUCKETS_PER_PARTITION: usize = 512 * 1024;
/// Prefetch bucket writes during Phase 2 when a partition slice exceeds 256 KiB (half of L2).
const PARTITION_PREFETCH_MIN_BUCKETS: usize = 32 * 1024;
/// Maximum `local_bucket` representable in `u32` alongside `TAG_HASH_BITS`.
const MAX_BUCKETS_PER_PARTITION: usize = 1 << (32 - TAG_HASH_BITS);

/// A build entry in a bucket chain.
pub(crate) trait EntryLink {
    fn row_ptr(&self) -> RowPtr;

    fn next(&self) -> u64;

    /// Patches the link during Phase 2 bucket chaining.
    fn set_next(&mut self, next: u64);
}

/// Compact 8-byte staged item produced by Phase 1 radix scatter.
#[derive(Clone, Copy)]
#[repr(C)]
struct PartitionEntry {
    /// `(local_bucket << TAG_HASH_BITS) | (hash & TAG_HASH_MASK)`.
    bucket_and_tag: u32,
    /// Index of the entry within its chunk's contiguous arena (`base_ptr.add(row_index)`).
    row_index: u32,
}

/// One chunk's entries partitioned into `num_partitions` contiguous slices.
pub(crate) struct StagedChunk {
    /// Address of element 0 (`*mut E`) in the chunk's arena owned by `BasicHashJoinState::arenas`.
    base_ptr: usize,
    entries: Vec<PartitionEntry>,
    offsets: [u32; MAX_PARTITIONS + 1],
}

struct SyncState {
    chunks_staged: usize,
    partitions_done: usize,
    aborted: bool,
    staged_chunks: Vec<StagedChunk>,
    published: Option<Arc<Vec<StagedChunk>>>,
}

pub(crate) struct PartitionedBuildState {
    chunks_total: usize,
    num_partitions: usize,
    part_shift: u32,
    buckets_per_partition: usize,
    hash_shift: usize,
    bucket_mask: usize,
    next_partition: AtomicUsize,
    sync: Mutex<SyncState>,
    ready: Condvar,
}

struct PartitionPanicGuard<'a> {
    state: &'a PartitionedBuildState,
    armed: bool,
}

impl Drop for PartitionPanicGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.state.abort();
        }
    }
}

impl PartitionedBuildState {
    /// Create partitioned build state if `row_num` and `chunks_total` qualify.
    pub(crate) fn try_new(
        row_num: usize,
        capacity: usize,
        hash_shift: usize,
        chunks_total: usize,
    ) -> Option<Self> {
        if row_num < PARTITION_BUILD_MIN_ROWS || chunks_total == 0 {
            return None;
        }
        Self::new_with_capacity(capacity, hash_shift, chunks_total)
    }

    /// Create partitioned build state unconditionally (for unit tests exercising the exact path
    /// on small tables as well as production calls via `try_new`).
    pub(crate) fn new_with_capacity(
        capacity: usize,
        hash_shift: usize,
        chunks_total: usize,
    ) -> Option<Self> {
        debug_assert!(capacity.is_power_of_two());
        if chunks_total == 0 || capacity < MIN_PARTITIONS {
            return None;
        }

        let desired = capacity
            .div_ceil(TARGET_BUCKETS_PER_PARTITION)
            .next_power_of_two();
        let num_partitions = desired
            .clamp(MIN_PARTITIONS, MAX_PARTITIONS)
            .min(capacity)
            .next_power_of_two();
        let partition_bits = num_partitions.trailing_zeros();
        let capacity_bits = capacity.trailing_zeros();
        let part_shift = capacity_bits - partition_bits;
        let buckets_per_partition = 1usize << part_shift;

        if buckets_per_partition > MAX_BUCKETS_PER_PARTITION {
            return None;
        }

        Some(Self {
            chunks_total,
            num_partitions,
            part_shift,
            buckets_per_partition,
            hash_shift,
            bucket_mask: capacity - 1,
            next_partition: AtomicUsize::new(0),
            sync: Mutex::new(SyncState {
                chunks_staged: 0,
                partitions_done: 0,
                aborted: false,
                staged_chunks: Vec::with_capacity(chunks_total),
                published: None,
            }),
            ready: Condvar::new(),
        })
    }

    /// Phase 1: radix-scatter a chunk's `(hash, row_index)` pairs into `num_partitions` slices.
    /// Does not publish yet so the caller can first store the owning arena in `BasicHashJoinState`.
    ///
    /// # Safety
    /// `base_ptr` must be the start of a contiguous slice of `hashes.len()` initialized entries
    /// (each with `next == 0`) that remains alive and unmoved through the probe phase.
    pub(crate) unsafe fn scatter_chunk<E>(&self, base_ptr: *mut E, hashes: &[u64]) -> StagedChunk {
        let num_rows = hashes.len();
        debug_assert!(num_rows <= u32::MAX as usize);

        let num_partitions = self.num_partitions;
        let hash_shift = self.hash_shift;
        let bucket_mask = self.bucket_mask;
        let part_shift = self.part_shift;
        let local_bucket_mask = (self.buckets_per_partition - 1) as u32;

        let mut counts = [0u32; MAX_PARTITIONS];
        for &h in hashes {
            let bucket = ((h >> hash_shift) as usize) & bucket_mask;
            let part = bucket >> part_shift;
            // SAFETY: `bucket < capacity == num_partitions << part_shift`, so `part < num_partitions <= MAX_PARTITIONS`.
            unsafe { *counts.get_unchecked_mut(part) += 1 };
        }

        let mut offsets = [0u32; MAX_PARTITIONS + 1];
        let mut cursors = [0u32; MAX_PARTITIONS];
        let mut sum = 0u32;
        for p in 0..num_partitions {
            offsets[p] = sum;
            cursors[p] = sum;
            sum += counts[p];
        }
        offsets[num_partitions] = sum;

        let mut entries: Vec<PartitionEntry> = Vec::with_capacity(num_rows);
        let out_ptr = entries.as_mut_ptr();
        for (row_index, &h) in hashes.iter().enumerate() {
            let bucket = ((h >> hash_shift) as usize) & bucket_mask;
            let part = bucket >> part_shift;
            let local_bucket = (bucket as u32) & local_bucket_mask;
            let bucket_and_tag =
                (local_bucket << TAG_HASH_BITS) | ((h as u32) & (TAG_HASH_MASK as u32));
            // SAFETY: `part < num_partitions`, and each partition writes exactly `counts[part]`
            // disjoint slots within `0..num_rows`.
            unsafe {
                let pos = *cursors.get_unchecked(part) as usize;
                *cursors.get_unchecked_mut(part) = (pos + 1) as u32;
                out_ptr.add(pos).write(PartitionEntry {
                    bucket_and_tag,
                    row_index: row_index as u32,
                });
            }
        }
        // SAFETY: all `num_rows` slots in `entries` were written above.
        unsafe { entries.set_len(num_rows) };

        StagedChunk {
            base_ptr: base_ptr as usize,
            entries,
            offsets,
        }
    }

    /// Publish one completed chunk from Phase 1. Must be called AFTER the chunk's arena is stored
    /// in shared state so Phase 2 threads observe a stable backing allocation.
    pub(crate) fn publish_chunk(&self, chunk: Option<StagedChunk>) {
        let mut sync = self.sync.lock().unwrap_or_else(PoisonError::into_inner);
        if sync.aborted {
            return;
        }
        if let Some(chunk) = chunk
            && !chunk.entries.is_empty()
        {
            sync.staged_chunks.push(chunk);
        }
        sync.chunks_staged += 1;
        if sync.chunks_staged == self.chunks_total {
            let staged = std::mem::take(&mut sync.staged_chunks);
            if staged.is_empty() {
                sync.partitions_done = self.num_partitions;
            } else {
                sync.published = Some(Arc::new(staged));
            }
            self.ready.notify_all();
        }
    }

    /// Abort the partitioned build after an error or panic so sibling workers never wait.
    pub(crate) fn abort(&self) {
        let mut sync = self.sync.lock().unwrap_or_else(PoisonError::into_inner);
        sync.aborted = true;
        sync.staged_chunks.clear();
        sync.published = None;
        self.ready.notify_all();
    }

    /// Phase 2: wait for all Phase 1 chunks, then steal and populate one bucket partition without
    /// atomics. Returns `true` if a partition was built by this call, or `false` once every
    /// partition has completed (and all temporary staging buffers have been freed) or aborted.
    ///
    /// # Safety
    /// - `pointers_base` must point to a zero-initialized buffer of `capacity` `u64`s that is not
    ///   read by any probe thread until `build_next_partition` returns `false`.
    /// - Every `StagedChunk::base_ptr` published into `self` must point to a live contiguous
    ///   slice of `E` entries with `next == 0`.
    pub(crate) unsafe fn build_next_partition<E: EntryLink>(
        &self,
        pointers_base: *mut u64,
        capacity: usize,
    ) -> bool {
        debug_assert_eq!(capacity, self.num_partitions * self.buckets_per_partition);

        let chunks = {
            let mut sync = self.sync.lock().unwrap_or_else(PoisonError::into_inner);
            while sync.chunks_staged < self.chunks_total && !sync.aborted {
                sync = self
                    .ready
                    .wait(sync)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            if sync.aborted || sync.partitions_done == self.num_partitions {
                return false;
            }
            sync.published.clone()
        };

        let Some(chunks) = chunks else {
            return false;
        };

        let part = self.next_partition.fetch_add(1, Ordering::Relaxed);
        if part >= self.num_partitions {
            drop(chunks);
            let mut sync = self.sync.lock().unwrap_or_else(PoisonError::into_inner);
            while sync.partitions_done < self.num_partitions && !sync.aborted {
                sync = self
                    .ready
                    .wait(sync)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            return false;
        }

        let mut guard = PartitionPanicGuard {
            state: self,
            armed: true,
        };

        let part_start = part * self.buckets_per_partition;
        // SAFETY: Each `part` in `0..self.num_partitions` is claimed at most once via
        // `next_partition.fetch_add(1)`, so `[part_start..part_start + buckets_per_partition]`
        // is strictly disjoint across all concurrent workers and within `0..capacity`.
        let part_pointers = unsafe {
            std::slice::from_raw_parts_mut(
                pointers_base.add(part_start),
                self.buckets_per_partition,
            )
        };

        if self.buckets_per_partition >= PARTITION_PREFETCH_MIN_BUCKETS {
            unsafe { Self::fill_partition::<E, true>(part, &chunks, part_pointers) };
        } else {
            unsafe { Self::fill_partition::<E, false>(part, &chunks, part_pointers) };
        }

        // Drop our `Arc` handle before the final partition clears `sync.published` so staging
        // memory is reclaimed as soon as the last partition finishes.
        drop(chunks);
        guard.armed = false;

        let mut sync = self.sync.lock().unwrap_or_else(PoisonError::into_inner);
        sync.partitions_done += 1;
        if sync.partitions_done == self.num_partitions {
            sync.published = None;
            self.ready.notify_all();
        }
        true
    }

    unsafe fn fill_partition<E: EntryLink, const PREFETCH: bool>(
        part: usize,
        chunks: &[StagedChunk],
        part_pointers: &mut [u64],
    ) {
        let buckets_ptr = part_pointers.as_mut_ptr();
        for chunk in chunks {
            let start = chunk.offsets[part] as usize;
            let end = chunk.offsets[part + 1] as usize;
            if start == end {
                continue;
            }
            let slice = &chunk.entries[start..end];
            let base_ptr = chunk.base_ptr as *mut E;
            let len = slice.len();

            if PREFETCH && len > PREFETCH_DISTANCE {
                for item in &slice[..PREFETCH_DISTANCE] {
                    let local_bucket = (item.bucket_and_tag >> TAG_HASH_BITS) as usize;
                    // SAFETY: `local_bucket < part_pointers.len()`.
                    unsafe { prefetch_write_data::<_, 3>(buckets_ptr.add(local_bucket)) };
                }
                let main_len = len - PREFETCH_DISTANCE;
                for i in 0..main_len {
                    // SAFETY:
                    // - `i + PREFETCH_DISTANCE < len`, `local_bucket < part_pointers.len()`.
                    // - Each `row_index` in `chunk` was scattered into exactly one partition,
                    //   so `base_ptr.add(row_index)` is exclusively visited by this partition.
                    unsafe {
                        let ahead_bucket =
                            (slice.get_unchecked(i + PREFETCH_DISTANCE).bucket_and_tag
                                >> TAG_HASH_BITS) as usize;
                        prefetch_write_data::<_, 3>(buckets_ptr.add(ahead_bucket));

                        let item = *slice.get_unchecked(i);
                        Self::insert_partition_item(buckets_ptr, base_ptr, item);
                    }
                }
                for i in main_len..len {
                    // SAFETY: same as above.
                    unsafe {
                        let item = *slice.get_unchecked(i);
                        Self::insert_partition_item(buckets_ptr, base_ptr, item);
                    }
                }
            } else {
                for &item in slice {
                    // SAFETY: same as above.
                    unsafe {
                        Self::insert_partition_item(buckets_ptr, base_ptr, item);
                    }
                }
            }
        }
    }

    #[inline(always)]
    unsafe fn insert_partition_item<E: EntryLink>(
        buckets_ptr: *mut u64,
        base_ptr: *mut E,
        item: PartitionEntry,
    ) {
        let local_bucket = (item.bucket_and_tag >> TAG_HASH_BITS) as usize;
        let tag_mask = tag_from_bits(item.bucket_and_tag as u64);
        let entry_ptr = unsafe { base_ptr.add(item.row_index as usize) };
        debug_assert_eq!(entry_ptr as u64 & TAG_MASK, 0);
        let new_header = (entry_ptr as u64) | tag_mask;

        let bucket_slot = unsafe { buckets_ptr.add(local_bucket) };
        let old_header = unsafe { *bucket_slot };
        unsafe { *bucket_slot = combine_header(new_header, old_header) };
        // Phase 1 already initialized `entry.next = 0`, so empty buckets (~75–85% of inserts)
        // avoid a DRAM write back to the arena entry altogether.
        if old_header != 0 {
            unsafe { (*entry_ptr).set_next(remove_header_tag(old_header)) };
        }
    }
}
