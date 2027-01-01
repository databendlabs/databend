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

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_column::bitmap::Bitmap;
use databend_common_hashtable::RowPtr;

use super::HashJoinHashtableLike;
use super::hashjoin_hashtable::BucketPrefetcher;
use super::hashjoin_hashtable::hash_bits;
use super::partitioned_build::EntryLink;
use super::partitioned_build::PartitionedBuildState;
use super::partitioned_build::StagedChunk;
use super::probe::combine_header;
use super::probe::early_filtering_matched_probe_buckets;
use super::probe::early_filtering_probe_buckets;
use super::probe::new_header;
use super::probe::probe_buckets;
use super::probe::remove_header_tag;

pub const STRING_EARLY_SIZE: usize = 4;
pub struct StringRawEntry {
    pub row_ptr: RowPtr,
    pub length: u32,
    pub early: [u8; STRING_EARLY_SIZE],
    pub key: *mut u8,
    pub next: u64,
}

impl StringRawEntry {
    /// # Safety
    /// `self.key` must point to `self.length` live bytes.
    #[inline(always)]
    pub(crate) unsafe fn key_equals(&self, key: &[u8]) -> bool {
        let key_len = key.len();
        let min_len = std::cmp::min(STRING_EARLY_SIZE, key_len);
        if self.length as usize != key_len || key[0..min_len] != self.early[0..min_len] {
            return false;
        }
        if key_len <= STRING_EARLY_SIZE {
            return true;
        }
        let entry_key = unsafe { std::slice::from_raw_parts(self.key as *const u8, key_len) };
        key[STRING_EARLY_SIZE..] == entry_key[STRING_EARLY_SIZE..]
    }
}

impl EntryLink for StringRawEntry {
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

pub struct HashJoinStringHashTable<const UNIQUE: bool = false> {
    pub(crate) pointers: Box<[u64]>,
    pub(crate) atomic_pointers: *mut AtomicU64,
    pub(crate) capacity: usize,
    pub(crate) hash_shift: usize,
    pub(crate) partitioned_build: Option<PartitionedBuildState>,
}

unsafe impl<const UNIQUE: bool> Send for HashJoinStringHashTable<UNIQUE> {}

unsafe impl<const UNIQUE: bool> Sync for HashJoinStringHashTable<UNIQUE> {}

impl<const UNIQUE: bool> HashJoinStringHashTable<UNIQUE> {
    pub fn with_build_row_num(row_num: usize) -> Self {
        let capacity = std::cmp::max((row_num * 2).next_power_of_two(), 1 << 10);
        let mut hashtable = Self {
            pointers: unsafe { Box::new_zeroed_slice(capacity).assume_init() },
            atomic_pointers: std::ptr::null_mut(),
            capacity,
            hash_shift: (hash_bits() - capacity.trailing_zeros()) as usize,
            partitioned_build: None,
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
    /// `base_ptr` must point to a contiguous slice of `hashes.len()` initialized `StringRawEntry`s
    /// (with `next == 0`) that remain alive through the probe phase.
    pub(crate) unsafe fn scatter_chunk(
        &self,
        base_ptr: *mut StringRawEntry,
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
        // SAFETY: `self.atomic_pointers` retains mutable provenance over `self.capacity` bucket
        // slots, and no probe thread reads `self.pointers` until every worker completes build.
        unsafe {
            state.build_next_partition::<StringRawEntry>(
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
    pub(crate) unsafe fn insert_hashed(&self, hash: u64, entry_ptr: *mut StringRawEntry) {
        let index = ((hash >> self.hash_shift) as usize) & (self.capacity - 1);
        let new_header = new_header(entry_ptr as u64, hash);
        // SAFETY: `index < self.capacity`. No probe thread reads the bucket array or entry links
        // until after the build-final pipeline barrier synchronizes all builders.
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

impl<const UNIQUE: bool> HashJoinHashtableLike for HashJoinStringHashTable<UNIQUE> {
    type Key = [u8];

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
        while ptr != 0 {
            let raw_entry = unsafe { &*(ptr as *const StringRawEntry) };
            if unsafe { raw_entry.key_equals(key) } {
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

    use databend_common_column::bitmap::MutableBitmap;
    use databend_common_hashtable::hash_join_fast_string_hash;

    use super::*;

    fn verify_string_table_parity<const UNIQUE: bool>() {
        const THREADS: usize = 16;
        let samples_per_thread: Vec<Vec<Vec<u8>>> = (0..THREADS)
            .map(|t| {
                // Empty, 1..=4 byte short keys (hit <= STRING_EARLY_SIZE fast path), shared-prefix
                // long keys, and cross-thread duplicates.
                let mut v = vec![
                    b"".to_vec(),
                    b"A".to_vec(),
                    b"US".to_vec(),
                    b"ABCD".to_vec(),
                    b"shared_dup_key".to_vec(),
                ];
                for i in 0..128usize {
                    v.push(format!("pref_{t:02}_{i:04}").into_bytes());
                }
                v
            })
            .collect();

        let total: usize = samples_per_thread.iter().map(Vec::len).sum();
        let direct = Arc::new(HashJoinStringHashTable::<UNIQUE>::with_build_row_num(total));
        let partitioned = Arc::new(
            HashJoinStringHashTable::<UNIQUE>::with_forced_partitioned_build(total, THREADS),
        );
        assert!(partitioned.is_partitioned());

        let expected: HashSet<Vec<u8>> = samples_per_thread
            .iter()
            .flat_map(|c| c.iter().cloned())
            .collect();

        let make_arenas = || -> Vec<(Vec<StringRawEntry>, Vec<u8>)> {
            samples_per_thread
                .iter()
                .enumerate()
                .map(|(t, keys)| {
                    let total_bytes: usize = keys.iter().map(Vec::len).sum();
                    let mut byte_buf = Vec::with_capacity(total_bytes);
                    let mut entries = Vec::with_capacity(keys.len());
                    for (i, k) in keys.iter().enumerate() {
                        let offset = byte_buf.len();
                        byte_buf.extend_from_slice(k);
                        let mut early = [0u8; STRING_EARLY_SIZE];
                        let n = k.len().min(STRING_EARLY_SIZE);
                        early[..n].copy_from_slice(&k[..n]);
                        entries.push(StringRawEntry {
                            row_ptr: RowPtr {
                                chunk_index: t as u32,
                                row_index: i as u32,
                            },
                            length: k.len() as u32,
                            early,
                            // Temporary offset; patched to actual pointer once `byte_buf` stops growing.
                            key: offset as *mut u8,
                            next: 0,
                        });
                    }
                    let base = byte_buf.as_mut_ptr();
                    for entry in &mut entries {
                        entry.key = unsafe { base.add(entry.key as usize) };
                    }
                    (entries, byte_buf)
                })
                .collect()
        };

        let mut direct_arenas = make_arenas();
        let mut part_arenas = make_arenas();

        std::thread::scope(|s| {
            let d_refs: Vec<(usize, usize)> = direct_arenas
                .iter_mut()
                .map(|(e, _)| (e.as_mut_ptr() as usize, e.len()))
                .collect();
            let p_refs: Vec<(usize, usize)> = part_arenas
                .iter_mut()
                .map(|(e, _)| (e.as_mut_ptr() as usize, e.len()))
                .collect();

            for t in 0..THREADS {
                let d = direct.clone();
                let p = partitioned.clone();
                let keys = &samples_per_thread[t];
                let (d_ptr, len) = d_refs[t];
                let (p_ptr, _) = p_refs[t];
                s.spawn(move || {
                    let d_base = d_ptr as *mut StringRawEntry;
                    let p_base = p_ptr as *mut StringRawEntry;
                    let mut hashes = Vec::with_capacity(len);
                    for (i, k) in keys.iter().enumerate() {
                        let h = hash_join_fast_string_hash(k);
                        unsafe { d.insert_hashed(h, d_base.add(i)) };
                        hashes.push(h);
                    }
                    let staged = unsafe { p.scatter_chunk(p_base, &hashes) };
                    p.publish_staged_chunk(Some(staged));
                    while p.build_next_partition() {}
                });
            }
        });

        let mut probe_keys: Vec<Vec<u8>> = vec![
            b"".to_vec(),
            b"A".to_vec(),
            b"B".to_vec(),
            b"US".to_vec(),
            b"EU".to_vec(),
            b"ABCD".to_vec(),
            b"ABCE".to_vec(),
            b"ABCDE".to_vec(),
            b"shared_dup_key".to_vec(),
            b"pref_00_0000".to_vec(),
            b"pref_15_0127".to_vec(),
            b"pref_99_9999".to_vec(),
        ];
        for i in 0..256 {
            probe_keys.push(format!("pref_{:02}_{:04}", i % THREADS, i % 150).into_bytes());
        }

        let mut partial_nulls = MutableBitmap::with_capacity(probe_keys.len());
        for i in 0..probe_keys.len() {
            partial_nulls.push(i % 4 != 0);
        }
        let bitmaps = [
            None,
            Some(partial_nulls.into()),
            Some(Bitmap::new_constant(false, probe_keys.len())),
        ];

        for bitmap in bitmaps {
            for tbl in [&direct, &partitioned] {
                let mut h_probe: Vec<u64> = probe_keys
                    .iter()
                    .map(|k| hash_join_fast_string_hash(k))
                    .collect();
                let _ = tbl.probe(&mut h_probe, bitmap.clone());

                let mut h_ef: Vec<u64> = probe_keys
                    .iter()
                    .map(|k| hash_join_fast_string_hash(k))
                    .collect();
                let mut matched = Vec::new();
                let mut unmatched = Vec::new();
                let (m, u) = tbl.early_filtering_probe(
                    &mut h_ef,
                    bitmap.clone(),
                    &mut matched,
                    &mut unmatched,
                );
                assert_eq!(m + u, probe_keys.len());

                let mut h_efm: Vec<u64> = probe_keys
                    .iter()
                    .map(|k| hash_join_fast_string_hash(k))
                    .collect();
                let mut sel = Vec::new();
                let m2 = tbl.early_filtering_matched_probe(&mut h_efm, bitmap.clone(), &mut sel);
                assert_eq!(m2, m);
                assert_eq!(sel, matched);

                let matched_set: HashSet<usize> = matched.iter().map(|&idx| idx as usize).collect();
                let unmatched_set: HashSet<usize> =
                    unmatched.iter().map(|&idx| idx as usize).collect();
                assert_eq!(matched_set.len(), matched.len());
                assert_eq!(unmatched_set.len(), unmatched.len());

                for (i, k) in probe_keys.iter().enumerate() {
                    let is_valid = bitmap.as_ref().is_none_or(|b| b.get_bit(i));
                    let want = is_valid && expected.contains(k);
                    assert_eq!(tbl.next_contains(k, h_probe[i]), want);
                    if matched_set.contains(&i) {
                        assert!(!unmatched_set.contains(&i));
                        assert_eq!(tbl.next_contains(k, h_ef[i]), want);
                        assert_eq!(tbl.next_contains(k, h_efm[i]), want);
                    } else {
                        assert!(unmatched_set.contains(&i));
                        assert!(!want, "early filtering must never produce false negatives");
                    }
                }
            }
        }
    }

    #[test]
    fn concurrent_string_table_direct_and_partitioned_parity() {
        verify_string_table_parity::<false>();
        verify_string_table_parity::<true>();
    }
}
