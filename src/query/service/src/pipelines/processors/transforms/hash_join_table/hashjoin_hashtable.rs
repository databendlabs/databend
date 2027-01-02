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

use std::intrinsics::prefetch_write_data;
use std::marker::PhantomData;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_column::bitmap::Bitmap;
use databend_common_hashtable::HashtableKeyable;
use databend_common_hashtable::RowPtr;

use super::HashJoinHashtableLike;
use super::partitioned_build::EntryLink;
use super::partitioned_build::PartitionedBuildState;
use super::partitioned_build::StagedChunk;
use super::probe::PREFETCH_DISTANCE;
use super::probe::combine_header;
use super::probe::early_filtering_matched_probe_buckets;
use super::probe::early_filtering_probe_buckets;
use super::probe::new_header;
use super::probe::probe_buckets;
use super::probe::remove_header_tag;
use super::probe::should_prefetch;

pub struct RawEntry<K> {
    pub row_ptr: RowPtr,
    pub key: K,
    pub next: u64,
}

impl<K> EntryLink for RawEntry<K> {
    #[inline(always)]
    fn row_ptr(&self) -> RowPtr {
        self.row_ptr
    }

    #[inline(always)]
    fn next(&self) -> u64 {
        self.next
    }

    #[inline(always)]
    fn set_next(&mut self, next: u64) {
        self.next = next;
    }
}

/// Prefetch the bucket of `hash` to write it.
#[inline(always)]
fn prefetch_bucket(buckets: *const AtomicU64, hash_shift: usize, bucket_mask: usize, hash: u64) {
    let idx = ((hash >> hash_shift) as usize) & bucket_mask;
    prefetch_write_data::<_, 3>(buckets.wrapping_add(idx));
}

/// Hash each build key once, ahead of its atomic bucket update. A ring keeps the hashes
/// in input order without allocating a second buffer proportional to the block size.
pub(crate) struct BucketPrefetcher<I> {
    ahead: I,
    hashes: [u64; PREFETCH_DISTANCE],
    next: usize,
    // Other builders update these buckets concurrently. Never borrow them as a &[u64].
    buckets: *const AtomicU64,
    hash_shift: usize,
    bucket_mask: usize,
    prefetch: bool,
}

impl<I: Iterator<Item = u64>> BucketPrefetcher<I> {
    pub(super) fn new(
        buckets: *const AtomicU64,
        hash_shift: usize,
        bucket_count: usize,
        mut ahead: I,
    ) -> Self {
        debug_assert!(bucket_count.is_power_of_two());
        let bucket_mask = bucket_count - 1;
        let prefetch = should_prefetch(bucket_count);
        let mut hashes = [0; PREFETCH_DISTANCE];
        for hash in hashes.iter_mut() {
            let Some(next) = ahead.next() else {
                break;
            };
            *hash = next;
            if prefetch {
                prefetch_bucket(buckets, hash_shift, bucket_mask, next);
            }
        }
        BucketPrefetcher {
            ahead,
            hashes,
            next: 0,
            buckets,
            hash_shift,
            bucket_mask,
            prefetch,
        }
    }

    /// The hash of the next key. The caller takes as many hashes as there are keys.
    #[inline(always)]
    pub(crate) fn next_hash(&mut self) -> u64 {
        let slot = self.next % PREFETCH_DISTANCE;
        self.next += 1;
        let hash = self.hashes[slot];
        if let Some(ahead) = self.ahead.next() {
            self.hashes[slot] = ahead;
            if self.prefetch {
                prefetch_bucket(self.buckets, self.hash_shift, self.bucket_mask, ahead);
            }
        }
        hash
    }
}

/// For SSE4.2, we use CRC32 to calculate the hash, and the hash type is u32.
#[inline(always)]
pub fn hash_bits() -> u32 {
    cfg_select! {
        target_feature = "sse4.2" => 32,
        _ => 64,
    }
}

pub struct HashJoinHashTable<K: HashtableKeyable, const UNIQUE: bool = false> {
    pub(crate) pointers: Box<[u64]>,
    pub(crate) atomic_pointers: *mut AtomicU64,
    pub(crate) capacity: usize,
    pub(crate) hash_shift: usize,
    pub(crate) partitioned_build: Option<PartitionedBuildState>,
    pub(crate) phantom: PhantomData<K>,
}

unsafe impl<K: HashtableKeyable + Send, const UNIQUE: bool> Send for HashJoinHashTable<K, UNIQUE> {}

unsafe impl<K: HashtableKeyable + Sync, const UNIQUE: bool> Sync for HashJoinHashTable<K, UNIQUE> {}

impl<K: HashtableKeyable, const UNIQUE: bool> HashJoinHashTable<K, UNIQUE> {
    pub fn with_build_row_num(row_num: usize) -> Self {
        let capacity = std::cmp::max((row_num * 2).next_power_of_two(), 1 << 10);
        let mut hashtable = Self {
            pointers: unsafe { Box::new_zeroed_slice(capacity).assume_init() },
            atomic_pointers: std::ptr::null_mut(),
            capacity,
            hash_shift: (hash_bits() - capacity.trailing_zeros()) as usize,
            partitioned_build: None,
            phantom: PhantomData,
        };
        hashtable.atomic_pointers = hashtable.pointers.as_mut_ptr().cast::<AtomicU64>();
        hashtable
    }

    pub(crate) fn with_build_row_num_and_chunks(row_num: usize, num_chunks: usize) -> Self {
        let mut hashtable = Self::with_build_row_num(row_num);
        hashtable.partitioned_build = PartitionedBuildState::try_new(
            row_num,
            hashtable.capacity,
            hashtable.hash_shift,
            num_chunks,
        );
        hashtable
    }

    #[cfg(test)]
    pub(crate) fn with_forced_partitioned_build(row_num: usize, num_chunks: usize) -> Self {
        let mut hashtable = Self::with_build_row_num(row_num);
        hashtable.partitioned_build = PartitionedBuildState::new_with_capacity(
            hashtable.capacity,
            hashtable.hash_shift,
            num_chunks,
        );
        hashtable
    }

    #[inline]
    pub(crate) fn is_partitioned(&self) -> bool {
        self.partitioned_build.is_some()
    }

    /// # Safety
    /// `base_ptr` must point to a contiguous slice of `hashes.len()` initialized `RawEntry<K>`s
    /// (with `next == 0`) that remain alive through the probe phase.
    pub(crate) unsafe fn scatter_chunk(
        &self,
        base_ptr: *mut RawEntry<K>,
        hashes: &[u64],
    ) -> StagedChunk {
        let state = self
            .partitioned_build
            .as_ref()
            .expect("scatter_chunk called on non-partitioned hash table");
        unsafe { state.scatter_chunk(base_ptr, hashes) }
    }

    pub(crate) fn publish_staged_chunk(&self, chunk: Option<StagedChunk>) {
        if let Some(state) = &self.partitioned_build {
            state.publish_chunk(chunk);
        }
    }

    pub(crate) fn abort_partitioned_build(&self) {
        if let Some(state) = &self.partitioned_build {
            state.abort();
        }
    }

    pub(crate) fn build_next_partition(&self) -> bool {
        let Some(state) = &self.partitioned_build else {
            return false;
        };
        // SAFETY: `self.atomic_pointers` retains mutable provenance over the `self.capacity`
        // bucket slots, and no probe thread reads `self.pointers` until every worker finishes
        // `build_next_partition`.
        unsafe {
            state.build_next_partition::<RawEntry<K>>(
                self.atomic_pointers.cast::<u64>(),
                self.capacity,
            )
        }
    }

    #[allow(clippy::not_unsafe_ptr_arg_deref)]
    pub(crate) fn bucket_prefetcher<I: Iterator<Item = u64>>(
        &self,
        ahead: I,
    ) -> BucketPrefetcher<I> {
        BucketPrefetcher::new(self.atomic_pointers, self.hash_shift, self.capacity, ahead)
    }

    /// # Safety
    /// `hash` must be the table hash of the key, and `entry_ptr` must point to a writable
    /// entry that stays alive through the probe phase.
    #[inline(always)]
    pub(crate) unsafe fn insert_hashed(&self, hash: u64, entry_ptr: *mut RawEntry<K>) {
        let index = ((hash >> self.hash_shift) as usize) & (self.capacity - 1);
        let new_header = new_header(entry_ptr as u64, hash);
        // SAFETY: `index < self.capacity`. No probe thread reads the bucket array or entry links
        // until after the build-final pipeline barrier synchronizes all builders, so relaxed CAS
        // ordering is sufficient for atomic head updates.
        let slot = unsafe { &*self.atomic_pointers.add(index) };
        let mut old_header = slot.load(Ordering::Relaxed);
        loop {
            match slot.compare_exchange_weak(
                old_header,
                combine_header(new_header, old_header),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(x) => old_header = x,
            }
        }

        unsafe { (*entry_ptr).next = remove_header_tag(old_header) };
    }
}

impl<K: HashtableKeyable, const UNIQUE: bool> HashJoinHashtableLike
    for HashJoinHashTable<K, UNIQUE>
{
    type Key = K;

    // Using hashes to probe hash table and converting them in-place to pointers for memory reuse.
    fn probe(&self, hashes: &mut [u64], bitmap: Option<Bitmap>) -> usize {
        probe_buckets(&self.pointers, self.hash_shift, hashes, bitmap)
    }

    // Perform early filtering probe, store matched indexes in `matched_selection` and store unmatched indexes
    // in `unmatched_selection`, return the number of matched and unmatched indexes.
    fn early_filtering_probe(
        &self,
        hashes: &mut [u64],
        bitmap: Option<Bitmap>,
        matched_selection: &mut Vec<u32>,
        unmatched_selection: &mut Vec<u32>,
    ) -> (usize, usize) {
        early_filtering_probe_buckets(
            &self.pointers,
            self.hash_shift,
            hashes,
            bitmap,
            matched_selection,
            unmatched_selection,
        )
    }

    // Perform early filtering probe and store matched indexes in `selection`, return the number of matched indexes.
    fn early_filtering_matched_probe(
        &self,
        hashes: &mut [u64],
        bitmap: Option<Bitmap>,
        selection: &mut Vec<u32>,
    ) -> usize {
        early_filtering_matched_probe_buckets(
            &self.pointers,
            self.hash_shift,
            hashes,
            bitmap,
            selection,
        )
    }

    fn next_contains(&self, key: &Self::Key, mut ptr: u64) -> bool {
        loop {
            if ptr == 0 {
                break;
            }
            let raw_entry = unsafe { &*(ptr as *const RawEntry<K>) };
            if key == &raw_entry.key {
                return true;
            }
            ptr = raw_entry.next;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::Barrier;

    use databend_common_column::bitmap::MutableBitmap;
    use databend_common_hashtable::FastHash;

    use super::super::probe::PREFETCH_MIN_BYTES;
    use super::super::probe::TAG_MASK;
    use super::super::probe::early_filtering;
    use super::super::probe::tag;
    use super::*;

    #[test]
    fn bucket_prefetch_preserves_hash_order() {
        for rows in [1, PREFETCH_MIN_BYTES / size_of::<u64>() / 2] {
            let table = HashJoinHashTable::<u64>::with_build_row_num(rows);
            assert_eq!(should_prefetch(table.pointers.len()), rows > 1);
            // Include short blocks, exact multiples of the ring size and a partial tail.
            for len in 0..=3 * PREFETCH_DISTANCE + 1 {
                let hashes = (0..len as u64).map(|key| key.hash());
                let mut ring = table.bucket_prefetcher(hashes.clone());
                for expected in hashes {
                    assert_eq!(ring.next_hash(), expected);
                }
            }
        }
    }

    #[test]
    fn header_bloom_tag_filters_empty_and_collisions() {
        // Every tag sets two distinct bits in bits 48..63 and never overlaps pointer bits.
        for bits in 0..64u64 {
            let t = tag(bits);
            assert_eq!(t & !TAG_MASK, 0);
            assert_eq!(t.count_ones(), 2);
            assert!(!early_filtering(0, bits));
        }

        // Empirical false-positive rate on single-entry buckets should be ~1/64 (1.56%).
        let mut fps = 0usize;
        for b in 0..64u64 {
            let hdr = new_header(0x1000, b);
            assert!(early_filtering(hdr, b));
            for p in 0..64u64 {
                if p != b && early_filtering(hdr, p) {
                    fps += 1;
                }
            }
        }
        assert_eq!(fps, 0, "distinct 6-bit tags must have zero collisions");

        // Verify explicit same-bucket different-tag rejection and same-bucket same-tag false
        // positive fallback to `next_contains`.
        let table = HashJoinHashTable::<u64>::with_build_row_num(64);
        let mut entry = Box::new(RawEntry {
            row_ptr: RowPtr {
                chunk_index: 0,
                row_index: 7,
            },
            key: 42u64,
            next: 0,
        });
        let inserted_hash = (5u64 << table.hash_shift) | 0b010_101;
        unsafe { table.insert_hashed(inserted_hash, &mut *entry) };

        // Same bucket, different tag -> rejected by all three probe methods without touching RawEntry.
        let diff_tag_hash = (5u64 << table.hash_shift) | 0b101_010;
        let mut h1 = [diff_tag_hash];
        assert_eq!(table.probe(&mut h1, None), 0);
        assert_eq!(h1[0], 0);

        let mut h2 = [diff_tag_hash];
        let mut matched = Vec::new();
        let mut unmatched = Vec::new();
        assert_eq!(
            table.early_filtering_probe(&mut h2, None, &mut matched, &mut unmatched),
            (0, 1)
        );
        assert!(matched.is_empty());
        assert_eq!(unmatched, vec![0]);

        let mut h3 = [diff_tag_hash];
        let mut sel = Vec::new();
        assert_eq!(
            table.early_filtering_matched_probe(&mut h3, None, &mut sel),
            0
        );
        assert!(sel.is_empty());

        // Same bucket, same tag (hash collision false positive) -> passes tag check, rejected by `next_contains`.
        let same_tag_hash = (5u64 << table.hash_shift) | 0b010_101;
        let mut h4 = [same_tag_hash];
        assert_eq!(table.probe(&mut h4, None), 1);
        assert_ne!(h4[0], 0);
        assert!(table.next_contains(&42u64, h4[0]));
        assert!(!table.next_contains(&999u64, h4[0]));
    }

    #[test]
    fn tag_separates_hashes_sharing_a_bucket_of_huge_tables() {
        // 32-bit hashes (SSE4.2 CRC) leave `32 - bucket_bits` free bits inside one bucket.
        for bucket_bits in [26u32, 28, 31] {
            let free_bits = 32 - bucket_bits;
            let bucket = 0x0ABC_DEF1u64 & ((1 << bucket_bits) - 1);
            let tags: HashSet<u64> = (0..1u64 << free_bits)
                .map(|low| tag((bucket << free_bits) | low))
                .collect();
            assert_eq!(tags.len(), 1 << free_bits);
        }
    }

    fn verify_fixed_table_parity<const UNIQUE: bool>() {
        const THREADS: usize = 16;
        const PER_THREAD: usize = 1024;
        const TOTAL: usize = THREADS * PER_THREAD;

        let direct = Arc::new(HashJoinHashTable::<u64, UNIQUE>::with_build_row_num(TOTAL));
        let partitioned = Arc::new(
            HashJoinHashTable::<u64, UNIQUE>::with_forced_partitioned_build(TOTAL, THREADS),
        );
        assert!(partitioned.is_partitioned());

        // Mix unique keys and heavy duplicate keys (mod 17) to exercise long collision chains.
        let mut direct_arenas: Vec<Vec<RawEntry<u64>>> = (0..THREADS)
            .map(|t| {
                (0..PER_THREAD)
                    .map(|i| {
                        let key = if i % 4 == 0 {
                            (i % 17) as u64
                        } else {
                            (t * PER_THREAD + i) as u64 * 3 + 100
                        };
                        RawEntry {
                            row_ptr: RowPtr {
                                chunk_index: t as u32,
                                row_index: i as u32,
                            },
                            key,
                            next: 0,
                        }
                    })
                    .collect()
            })
            .collect();
        let mut part_arenas: Vec<Vec<RawEntry<u64>>> = direct_arenas
            .iter()
            .map(|chunk| {
                chunk
                    .iter()
                    .map(|e| RawEntry {
                        row_ptr: e.row_ptr,
                        key: e.key,
                        next: 0,
                    })
                    .collect()
            })
            .collect();

        let expected: HashSet<u64> = direct_arenas
            .iter()
            .flat_map(|c| c.iter().map(|e| e.key))
            .collect();

        std::thread::scope(|s| {
            let direct_refs: Vec<_> = direct_arenas
                .iter_mut()
                .map(|v| (v.as_mut_ptr() as usize, v.len()))
                .collect();
            let part_refs: Vec<_> = part_arenas
                .iter_mut()
                .map(|v| (v.as_mut_ptr() as usize, v.len()))
                .collect();

            for t in 0..THREADS {
                let d = direct.clone();
                let p = partitioned.clone();
                let (d_ptr, len) = direct_refs[t];
                let (p_ptr, _) = part_refs[t];
                s.spawn(move || {
                    let d_base = d_ptr as *mut RawEntry<u64>;
                    let p_base = p_ptr as *mut RawEntry<u64>;
                    let mut hashes = Vec::with_capacity(len);
                    for i in 0..len {
                        unsafe {
                            let h = (*d_base.add(i)).key.fast_hash();
                            d.insert_hashed(h, d_base.add(i));
                            hashes.push(h);
                        }
                    }
                    let staged = unsafe { p.scatter_chunk(p_base, &hashes) };
                    p.publish_staged_chunk(Some(staged));
                    while p.build_next_partition() {}
                });
            }
        });

        // Probe with hits, misses, and all-valid / partial-null / all-null bitmaps.
        let probe_keys: Vec<u64> = (0..4096u64)
            .map(|i| match i % 5 {
                0 => i % 17,
                1 => i * 3 + 100,
                _ => 9_000_000 + i,
            })
            .collect();
        let mut partial_nulls = MutableBitmap::with_capacity(probe_keys.len());
        for i in 0..probe_keys.len() {
            partial_nulls.push(i % 3 != 0);
        }
        let bitmaps = [
            None,
            Some(partial_nulls.into()),
            Some(Bitmap::new_constant(false, probe_keys.len())),
        ];

        for bitmap in bitmaps {
            for tbl in [&direct, &partitioned] {
                let mut h_probe: Vec<u64> = probe_keys.iter().map(|k| k.fast_hash()).collect();
                let _ = tbl.probe(&mut h_probe, bitmap.clone());

                let mut h_ef: Vec<u64> = probe_keys.iter().map(|k| k.fast_hash()).collect();
                let mut matched = Vec::new();
                let mut unmatched = Vec::new();
                let (m, u) = tbl.early_filtering_probe(
                    &mut h_ef,
                    bitmap.clone(),
                    &mut matched,
                    &mut unmatched,
                );
                assert_eq!(m + u, probe_keys.len());

                let mut h_efm: Vec<u64> = probe_keys.iter().map(|k| k.fast_hash()).collect();
                let mut sel = Vec::new();
                let m2 = tbl.early_filtering_matched_probe(&mut h_efm, bitmap.clone(), &mut sel);
                assert_eq!(m2, m);
                assert_eq!(sel, matched);

                let matched_set: HashSet<usize> = matched.iter().map(|&idx| idx as usize).collect();
                let unmatched_set: HashSet<usize> =
                    unmatched.iter().map(|&idx| idx as usize).collect();
                assert_eq!(matched_set.len(), matched.len());
                assert_eq!(unmatched_set.len(), unmatched.len());

                for (i, &k) in probe_keys.iter().enumerate() {
                    let is_valid = bitmap.as_ref().is_none_or(|b| b.get_bit(i));
                    let want = is_valid && expected.contains(&k);
                    assert_eq!(tbl.next_contains(&k, h_probe[i]), want);
                    if matched_set.contains(&i) {
                        assert!(!unmatched_set.contains(&i));
                        assert_eq!(tbl.next_contains(&k, h_ef[i]), want);
                        assert_eq!(tbl.next_contains(&k, h_efm[i]), want);
                    } else {
                        assert!(unmatched_set.contains(&i));
                        assert!(!want, "early filtering must never produce false negatives");
                    }
                }
            }
        }
    }

    #[test]
    fn concurrent_direct_and_partitioned_build_probe_parity() {
        verify_fixed_table_parity::<false>();
        verify_fixed_table_parity::<true>();
    }

    #[test]
    fn partitioned_build_abort_unblocks_waiters() {
        const THREADS: usize = 8;
        let table = Arc::new(HashJoinHashTable::<u64>::with_forced_partitioned_build(
            4096, THREADS,
        ));
        let barrier = Arc::new(Barrier::new(THREADS));

        std::thread::scope(|s| {
            for t in 0..THREADS {
                let tbl = table.clone();
                let b = barrier.clone();
                s.spawn(move || {
                    b.wait();
                    if t == 0 {
                        tbl.abort_partitioned_build();
                    } else {
                        assert!(!tbl.build_next_partition());
                    }
                });
            }
        });
    }

    #[test]
    fn large_1m_row_partitioned_build_and_probe_parity() {
        const THREADS: usize = 16;
        const CHUNK_ROWS: usize = 65_536;
        const TOTAL_ROWS: usize = THREADS * CHUNK_ROWS; // 1,048,576 rows (> PARTITION_BUILD_MIN_ROWS)

        let table = Arc::new(HashJoinHashTable::<u64>::with_build_row_num_and_chunks(
            TOTAL_ROWS, THREADS,
        ));
        assert!(table.is_partitioned());
        assert!(should_prefetch(table.pointers.len()));

        let mut arenas: Vec<Vec<RawEntry<u64>>> = (0..THREADS)
            .map(|t| {
                let base = (t * CHUNK_ROWS) as u64;
                (0..CHUNK_ROWS)
                    .map(|i| RawEntry {
                        row_ptr: RowPtr {
                            chunk_index: t as u32,
                            row_index: i as u32,
                        },
                        // Even numbers in [0, 2 * TOTAL_ROWS)
                        key: (base + i as u64) * 2,
                        next: 0,
                    })
                    .collect()
            })
            .collect();

        std::thread::scope(|s| {
            let ptrs: Vec<(usize, usize)> = arenas
                .iter_mut()
                .map(|v| (v.as_mut_ptr() as usize, v.len()))
                .collect();
            for (ptr, len) in ptrs {
                let tbl = table.clone();
                s.spawn(move || {
                    let base = ptr as *mut RawEntry<u64>;
                    let mut hashes = Vec::with_capacity(len);
                    for i in 0..len {
                        hashes.push(unsafe { (*base.add(i)).key.fast_hash() });
                    }
                    let staged = unsafe { tbl.scatter_chunk(base, &hashes) };
                    tbl.publish_staged_chunk(Some(staged));
                    while tbl.build_next_partition() {}
                });
            }
        });

        // Probe concurrently from 16 threads across both hits (even) and misses (odd).
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let tbl = table.clone();
                s.spawn(move || {
                    let start = (t * 8192) as u64;
                    let keys: Vec<u64> = (start..start + 8192).collect();

                    let mut h1: Vec<u64> = keys.iter().map(|k| k.fast_hash()).collect();
                    let _ = tbl.probe(&mut h1, None);

                    let mut h2: Vec<u64> = keys.iter().map(|k| k.fast_hash()).collect();
                    let mut sel = Vec::new();
                    let _ = tbl.early_filtering_matched_probe(&mut h2, None, &mut sel);

                    let mut hits1 = 0usize;
                    let mut hits2 = 0usize;
                    for (i, &k) in keys.iter().enumerate() {
                        let expect = k % 2 == 0;
                        let found1 = tbl.next_contains(&k, h1[i]);
                        let found2 = tbl.next_contains(&k, h2[i]);
                        assert_eq!(found1, expect);
                        assert_eq!(found2, expect);
                        hits1 += found1 as usize;
                        hits2 += found2 as usize;
                    }
                    assert_eq!(hits1, 4096);
                    assert_eq!(hits2, 4096);
                });
            }
        });
    }
}
