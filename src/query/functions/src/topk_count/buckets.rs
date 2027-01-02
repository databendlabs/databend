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

//! Two-pass exact L2-resident `u16` hash-bucket Heavy-Top-K (`ORDER BY COUNT(*) DESC LIMIT k`).
//!
//! Pass 1 hashes each row's grouping key tuple into `NUM_BUCKETS = 65536` buckets using a
//! per-worker L2-resident `Vec<u16>` (128 KiB), flushing overflows and final counts into a
//! shared `Vec<AtomicU64>` without per-row allocations or hash tables.
//!
//! After Pass 1, [`SharedBucketCounts::choose_buckets`] selects a small prefix of the heaviest
//! buckets (`<= 4096`) into an L1-resident 8 KiB [`BucketSelection`] bitset and records `outside`,
//! the maximum row count of any unselected bucket. Flat/uniform distributions abort immediately
//! to exact full aggregation.
//!
//! Pass 2 filters incoming blocks with [`BucketFilter`] using the 8 KiB bitset (with direct
//! dictionary-code and frame-of-reference fast paths) before feeding surviving rows into exact
//! aggregation. Any group outside the selected buckets has true count `<= outside`, so once Pass 2
//! produces at least `limit` exact groups with count `> outside` (or `>= outside` when `COUNT(*)`
//! is the sole `ORDER BY` key), the result is mathematically exact; otherwise execution falls back
//! to standard full aggregation.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::aggregate::group_hash_entry;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DictColumn;
use databend_common_expression::types::ForColumn;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::with_narrow_buffer;

/// Number of hash buckets (`2^16`): 128 KiB per worker as `Vec<u16>` (L2-resident),
/// 8 KiB as a bitset (L1-resident).
pub const NUM_BUCKETS: usize = 1 << 16;

/// Number of `u64` words in the 65536-bit L1-resident bucket selection bitmap.
const BITMAP_WORDS: usize = NUM_BUCKETS / 64;

/// Maximum number of heavy buckets selected for Pass 2 (6.25% of the bucket space).
pub const MAX_SELECTED_BUCKETS: usize = 4096;

/// Rows processed per L1-resident hash chunk in the general multi-key path.
const HASH_CHUNK: usize = 4096;

/// Minimum rows a Pass-1 worker accumulates before checking whether the input looks
/// uniformly unique (enabling early abort to full aggregation on unique keys like `WatchID`).
pub const EARLY_ABORT_SAMPLE_ROWS: u64 = 65_536;

/// Matches `NULL_HASH_VAL` in `databend_common_expression::aggregate::group_hash`.
const NULL_HASH_VAL: u64 = 0xd1cefa08eb382d69;

/// Fibonacci multiplier for avalanching all 64 hash bits into the top 16 bucket bits.
const BUCKET_MIX_MUL: u64 = 0x9e37_79b9_7f4a_7c15;

/// Returns whether `data_type` is supported as a grouping key for hash-bucket Top-K.
///
/// Covers integers, strings, binaries, booleans, dates, timestamps, decimals, and their
/// nullable wrappers. Excludes floating-point and nested/complex types.
pub fn is_topk_bucket_key_type(data_type: &DataType) -> bool {
    match data_type.remove_nullable() {
        DataType::Number(number) => number.is_integer(),
        DataType::Boolean
        | DataType::String
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampNtz
        | DataType::Decimal(_) => true,
        _ => false,
    }
}

/// Maps a deterministic 64-bit group hash to a `u16` bucket index in `0..NUM_BUCKETS`.
#[inline(always)]
pub fn hash_to_bucket(hash: u64) -> usize {
    (hash.wrapping_mul(BUCKET_MIX_MUL) >> 48) as usize
}

#[inline(always)]
fn merge_hash(a: u64, b: u64) -> u64 {
    a.wrapping_mul(NULL_HASH_VAL) ^ b
}

/// Matches `AggHash` for primitive integer/date/timestamp types in `group_hash.rs`.
#[inline(always)]
fn mix_u64(mut x: u64) -> u64 {
    x ^= x >> 32;
    x = x.wrapping_mul(0xd6e8feb86659fd93);
    x ^= x >> 32;
    x = x.wrapping_mul(0xd6e8feb86659fd93);
    x ^= x >> 32;
    x
}

/// Shared Pass-1 bucket totals accumulated across all local workers.
pub struct SharedBucketCounts {
    counts: Vec<AtomicU64>,
    total_rows: AtomicU64,
    finished_workers: AtomicUsize,
    flat_workers: AtomicUsize,
}

impl Default for SharedBucketCounts {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedBucketCounts {
    pub fn new() -> Self {
        let mut counts = Vec::with_capacity(NUM_BUCKETS);
        counts.resize_with(NUM_BUCKETS, || AtomicU64::new(0));
        Self {
            counts,
            total_rows: AtomicU64::new(0),
            finished_workers: AtomicUsize::new(0),
            flat_workers: AtomicUsize::new(0),
        }
    }

    #[inline(always)]
    pub fn add_bucket(&self, bucket: usize, count: u64) {
        self.counts[bucket].fetch_add(count, Ordering::Relaxed);
    }

    pub fn add_rows(&self, rows: u64) {
        self.total_rows.fetch_add(rows, Ordering::Relaxed);
    }

    pub fn mark_worker_finished(&self) {
        self.finished_workers.fetch_add(1, Ordering::Release);
    }

    pub fn finished_workers(&self) -> usize {
        self.finished_workers.load(Ordering::Acquire)
    }

    pub fn mark_worker_flat(&self) -> usize {
        self.flat_workers.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn flat_workers(&self) -> usize {
        self.flat_workers.load(Ordering::Relaxed)
    }

    pub fn total_rows(&self) -> u64 {
        // Callers observe `finished_workers()` with Acquire before reading totals.
        self.total_rows.load(Ordering::Relaxed)
    }

    /// Snapshot bucket counts after all Pass-1 workers have finished.
    pub fn snapshot(&self) -> Vec<u64> {
        let _ = self.finished_workers.load(Ordering::Acquire);
        self.counts
            .iter()
            .map(|c| c.load(Ordering::Relaxed))
            .collect()
    }

    /// Chooses the Pass-2 execution plan from the completed Pass-1 bucket histogram.
    pub fn choose_buckets(&self, limit: usize, has_secondary_sort: bool) -> BucketPlan {
        GlobalIORuntime::debug_assert_not_on_io_runtime("adaptive top-k bucket selection");
        let counts = self.snapshot();
        let total_rows = self.total_rows.load(Ordering::Relaxed);
        choose_buckets_from_counts(&counts, total_rows, limit, has_secondary_sort)
    }
}

/// Decision made after Pass 1 completes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BucketPlan {
    /// Input had zero rows (or limit == 0): aggregation output is guaranteed empty.
    Empty,
    /// Run Pass 2 filtering to the chosen heavy buckets and validate exact counts.
    Selected(BucketSelection),
    /// Buckets are too flat/few to benefit from filtered Pass 2: run full aggregation directly.
    Fallback,
}

/// L1-resident 8 KiB bitset of heavy buckets selected for Pass 2, together with the exact
/// upper bound (`outside`) on the row count of every unselected bucket.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BucketSelection {
    bits: Vec<u64>,
    pub outside: u64,
    pub selected_buckets: usize,
    pub selected_rows: u64,
}

impl BucketSelection {
    pub fn from_buckets(
        buckets: impl IntoIterator<Item = u16>,
        outside: u64,
        selected_rows: u64,
    ) -> Self {
        let mut bits = vec![0u64; BITMAP_WORDS];
        let mut selected_buckets = 0usize;
        for b in buckets {
            let idx = b as usize;
            let mask = 1u64 << (idx & 63);
            if (bits[idx >> 6] & mask) == 0 {
                bits[idx >> 6] |= mask;
                selected_buckets += 1;
            }
        }
        Self {
            bits,
            outside,
            selected_buckets,
            selected_rows,
        }
    }

    #[inline(always)]
    pub fn contains_bucket(&self, bucket: usize) -> bool {
        debug_assert!(bucket < NUM_BUCKETS);
        // SAFETY: `bits` always has length `BITMAP_WORDS = NUM_BUCKETS / 64`.
        unsafe { (*self.bits.get_unchecked(bucket >> 6) >> (bucket & 63)) & 1 != 0 }
    }

    #[inline(always)]
    pub fn contains_hash(&self, hash: u64) -> bool {
        self.contains_bucket(hash_to_bucket(hash))
    }

    /// Minimum exact group count required in Pass 2 to certify that a group cannot be beaten
    /// (or tied, when secondary `ORDER BY` keys exist) by any unselected group.
    #[inline]
    pub fn settle_threshold(&self, has_secondary_sort: bool) -> u64 {
        if has_secondary_sort {
            self.outside.saturating_add(1)
        } else {
            self.outside.max(1)
        }
    }
}

/// Pure bucket-selection algorithm over a completed 65536-bucket histogram.
pub fn choose_buckets_from_counts(
    counts: &[u64],
    total_rows: u64,
    limit: usize,
    has_secondary_sort: bool,
) -> BucketPlan {
    debug_assert_eq!(counts.len(), NUM_BUCKETS);
    if total_rows == 0 || limit == 0 {
        return BucketPlan::Empty;
    }

    let mut non_zero: Vec<(u64, u16)> = Vec::new();
    for (idx, &c) in counts.iter().enumerate() {
        if c > 0 {
            non_zero.push((c, idx as u16));
        }
    }
    if non_zero.is_empty() {
        return BucketPlan::Empty;
    }
    // If every non-empty bucket would be needed anyway, skip the Pass-2 bucket filter.
    if non_zero.len() <= limit {
        return BucketPlan::Fallback;
    }

    let max_m = MAX_SELECTED_BUCKETS.min(non_zero.len() - 1);
    if max_m == 0 {
        return BucketPlan::Fallback;
    }

    // Partition so `non_zero[..max_m]` holds the `max_m` heaviest buckets and `non_zero[max_m]`
    // is the exact heaviest bucket outside `0..max_m`.
    non_zero.select_nth_unstable_by(max_m, |a, b| b.0.cmp(&a.0));
    non_zero[..=max_m].sort_unstable_by_key(|a| std::cmp::Reverse(a.0));

    // Candidate prefix sizes from smallest (fewest surviving rows) to widest.
    let few = limit.saturating_mul(4).max(16).min(max_m);
    let mut candidates = [few, 64, 256, 1024, MAX_SELECTED_BUCKETS];
    for m in &mut candidates {
        *m = (*m).min(max_m);
    }

    let mut prev_m = 0usize;
    let mut fallback_m: Option<(usize, u64, u64)> = None;
    for &m in &candidates {
        if m == 0 || m <= prev_m {
            continue;
        }
        prev_m = m;

        // If we would retain almost every non-empty bucket, full aggregation is cheaper.
        let excluded_non_zero = non_zero.len() - m;
        if excluded_non_zero * 4 < m {
            continue;
        }

        let outside = non_zero[m].0;
        let threshold = if has_secondary_sort {
            outside.saturating_add(1)
        } else {
            outside.max(1)
        };
        if threshold == 0 {
            continue;
        }

        // Exact mathematical necessary condition: the selected buckets must be able to hold
        // at least `limit` groups of count >= `threshold`.
        let mut selected_rows = 0u64;
        let mut max_possible = 0u64;
        for &(c, _) in &non_zero[..m] {
            selected_rows = selected_rows.saturating_add(c);
            max_possible = max_possible.saturating_add(c / threshold);
        }
        if max_possible < limit as u64 {
            continue;
        }

        // Estimate background noise per bucket from unselected buckets.
        let bg_rows = total_rows.saturating_sub(selected_rows);
        let bg_avg = bg_rows as f64 / (NUM_BUCKETS - m) as f64;
        if bg_avg >= 4.0 {
            // Even the single heaviest bucket must rise clearly above the 5-sigma
            // uniform Poisson ceiling; otherwise the bucket distribution is flat.
            let uniform_ceiling = (bg_avg + 5.0 * bg_avg.sqrt()).ceil() as u64;
            if non_zero[0].0 <= uniform_ceiling {
                continue;
            }
        }
        let noise_est = if bg_avg >= 4.0 {
            bg_avg.round() as u64
        } else {
            0
        };

        // Plausible qualifying groups above uniform background noise: rejects flat/uniform
        // tables (such as unique primary keys) immediately after Pass 1.
        let plausible_groups: u64 = non_zero[..m]
            .iter()
            .map(|&(c, _)| c.saturating_sub(noise_est) / threshold)
            .sum();
        if plausible_groups < limit as u64 {
            continue;
        }

        // Prefer a smaller `m` immediately only when at least `limit` *distinct*
        // buckets stand clearly above `outside` + background noise. Counting at
        // most 1 per bucket prevents a single super-hot key (e.g. NULL or '')
        // from masking a plateau at `outside(m)` and stopping too early.
        let strong_threshold = outside.saturating_mul(2).max(threshold);
        let strong_buckets = non_zero[..m]
            .iter()
            .filter(|&&(c, _)| c.saturating_sub(bg_avg as u64) >= strong_threshold)
            .count();
        if strong_buckets >= limit {
            return BucketPlan::Selected(BucketSelection::from_buckets(
                non_zero[..m].iter().map(|&(_, b)| b),
                outside,
                selected_rows,
            ));
        }

        // Remember the widest feasible `m` in case no smaller prefix is strongly separated.
        fallback_m = Some((m, outside, selected_rows));
    }

    match fallback_m {
        Some((m, outside, selected_rows)) => BucketPlan::Selected(BucketSelection::from_buckets(
            non_zero[..m].iter().map(|&(_, b)| b),
            outside,
            selected_rows,
        )),
        None => BucketPlan::Fallback,
    }
}

/// Checks whether a worker's Pass-1 sample indicates a flat, nearly-unique key distribution
/// (such as a primary key / `WatchID`), where Pass 1 should abort early to full aggregation.
pub fn is_flat_unique_sample(rows: u64, occupied_buckets: usize, max_bucket: u64) -> bool {
    if rows < EARLY_ABORT_SAMPLE_ROWS {
        return false;
    }
    let avg = rows as f64 / NUM_BUCKETS as f64;
    // Upper tail bound of Poisson(avg) across 65536 buckets: any real heavy key with even
    // ~0.03% frequency exceeds this easily.
    let max_uniform_bound = (avg + 6.0 * avg.sqrt()).ceil().max(18.0) as u64;
    if max_bucket > max_uniform_bound {
        return false;
    }
    // Occupancy check when `avg <= 4.0` (before saturation): verifies >85% distinct keys.
    if avg <= 4.0 {
        let expected_85pct = (NUM_BUCKETS as f64) * (1.0 - (-0.85 * avg).exp());
        (occupied_buckets as f64) >= expected_85pct
    } else {
        true
    }
}

/// Per-worker Pass-1 hash-bucket counter with an L2-resident 128 KiB `u16` array.
pub struct BucketCounter {
    local: Vec<u16>,
    shared: Arc<SharedBucketCounts>,
    rows: u64,
    flushed_max: u64,
    checked_early_abort: bool,
    enable_early_abort: bool,
    hash_buf: Vec<u64>,
    dict_hash_bufs: Vec<Vec<u64>>,
    code_counts: Vec<u32>,
}

impl BucketCounter {
    pub fn new(shared: Arc<SharedBucketCounts>, num_keys: usize, enable_early_abort: bool) -> Self {
        Self {
            local: vec![0u16; NUM_BUCKETS],
            shared,
            rows: 0,
            flushed_max: 0,
            checked_early_abort: false,
            enable_early_abort,
            hash_buf: vec![0u64; HASH_CHUNK],
            dict_hash_bufs: vec![Vec::new(); num_keys],
            code_counts: Vec::new(),
        }
    }

    #[inline(always)]
    fn add_bucket(&mut self, bucket: usize, count: u32) {
        debug_assert!(bucket < NUM_BUCKETS);
        // SAFETY: `local` has fixed length `NUM_BUCKETS`.
        let slot = unsafe { self.local.get_unchecked_mut(bucket) };
        let next = *slot as u64 + count as u64;
        if next <= u16::MAX as u64 {
            *slot = next as u16;
        } else {
            self.shared.add_bucket(bucket, next);
            *slot = 0;
            self.flushed_max = self.flushed_max.max(next);
        }
    }

    /// Processes one input `DataBlock` into the L2-resident bucket table.
    ///
    /// Returns `Ok(true)` once if the early-abort probe concludes the stream looks uniformly
    /// unique and the caller should check whether enough workers agree to abort Pass 1.
    pub fn add_block(&mut self, block: &DataBlock, key_indices: &[usize]) -> Result<bool> {
        GlobalIORuntime::debug_assert_not_on_io_runtime("adaptive top-k pass1 bucket count");
        let num_rows = block.num_rows();
        if num_rows == 0 {
            return Ok(false);
        }
        debug_assert!(!key_indices.is_empty());

        if key_indices.len() == 1 {
            self.add_single_key_entry(block.get_by_offset(key_indices[0]), num_rows);
        } else {
            self.add_multi_key_block(block, key_indices, num_rows);
        }
        self.rows += num_rows as u64;

        if self.enable_early_abort
            && !self.checked_early_abort
            && self.rows >= EARLY_ABORT_SAMPLE_ROWS
        {
            self.checked_early_abort = true;
            let mut occupied = 0usize;
            let mut max_local = 0u16;
            for &c in &self.local {
                if c != 0 {
                    occupied += 1;
                    if c > max_local {
                        max_local = c;
                    }
                }
            }
            let max_bucket = self.flushed_max.max(max_local as u64);
            if is_flat_unique_sample(self.rows, occupied, max_bucket) {
                self.shared.mark_worker_flat();
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Flushes remaining local `u16` counts into `SharedBucketCounts` and marks worker finished.
    pub fn flush(&mut self) {
        for (bucket, slot) in self.local.iter_mut().enumerate() {
            let count = *slot;
            if count != 0 {
                self.shared.add_bucket(bucket, count as u64);
                *slot = 0;
            }
        }
        self.shared.add_rows(self.rows);
        self.rows = 0;
        self.shared.mark_worker_finished();
    }

    fn add_single_key_entry(&mut self, entry: &BlockEntry, num_rows: usize) {
        // 1. Constant column: hash once and add `num_rows`.
        if matches!(entry, BlockEntry::Const(..)) {
            let mut hash = [0u64; 1];
            group_hash_entry(&entry.slice(0..1), &mut hash, true);
            self.add_bucket(hash_to_bucket(hash[0]), num_rows as u32);
            return;
        }

        // 2. Single dictionary-encoded column: count codes in L1, hash each dict value once.
        if let Some((dict, validity)) = extract_dict(entry)
            && dict.values.len() <= num_rows
        {
            self.add_single_dict(dict, validity, num_rows);
            return;
        }

        // 3. Single FOR-encoded column (non-decimal integers/Date/Timestamp): hash in-place.
        if let Some((for_col, validity)) = extract_for(entry)
            && !matches!(for_col.data_type(), DataType::Decimal(_))
        {
            self.add_single_for(for_col, validity, num_rows);
            return;
        }

        // 4. General single-key chunked path (L1-resident hash buffer).
        for start in (0..num_rows).step_by(HASH_CHUNK) {
            let end = (start + HASH_CHUNK).min(num_rows);
            let len = end - start;
            let hashes = &mut self.hash_buf[..len];
            group_hash_entry(&entry.slice(start..end), hashes, true);
            for i in 0..len {
                let b = hash_to_bucket(self.hash_buf[i]);
                self.add_bucket(b, 1);
            }
        }
    }

    fn add_single_dict(&mut self, dict: &DictColumn, validity: Option<&Bitmap>, num_rows: usize) {
        let dict_len = dict.values.len();
        if dict_len == 0 {
            if validity.is_some() {
                self.add_bucket(hash_to_bucket(NULL_HASH_VAL), num_rows as u32);
            }
            return;
        }
        self.code_counts.clear();
        self.code_counts.resize(dict_len, 0);
        let mut nulls = 0u32;

        match validity {
            None => {
                with_narrow_buffer!(&dict.keys, |keys| {
                    for &k in keys.as_slice() {
                        self.code_counts[k as usize] += 1;
                    }
                });
            }
            Some(validity) => {
                with_narrow_buffer!(&dict.keys, |keys| {
                    for (&k, valid) in keys.as_slice().iter().zip(validity.iter()) {
                        if valid {
                            self.code_counts[k as usize] += 1;
                        } else {
                            nulls += 1;
                        }
                    }
                });
            }
        }

        let dict_hashes = &mut self.dict_hash_bufs[0];
        dict_hashes.resize(dict_len, 0);
        group_hash_entry(&BlockEntry::from(dict.values.clone()), dict_hashes, true);

        for idx in 0..dict_len {
            let c = self.code_counts[idx];
            if c > 0 {
                let b = hash_to_bucket(self.dict_hash_bufs[0][idx]);
                self.add_bucket(b, c);
            }
        }
        if nulls > 0 {
            self.add_bucket(hash_to_bucket(NULL_HASH_VAL), nulls);
        }
    }

    fn add_single_for(&mut self, for_col: &ForColumn, validity: Option<&Bitmap>, num_rows: usize) {
        for start in (0..num_rows).step_by(HASH_CHUNK) {
            let end = (start + HASH_CHUNK).min(num_rows);
            let len = end - start;
            let hashes = &mut self.hash_buf[..len];
            hash_for_slice::<true>(for_col, validity, start, end, hashes);
            for i in 0..len {
                let b = hash_to_bucket(self.hash_buf[i]);
                self.add_bucket(b, 1);
            }
        }
    }

    fn add_multi_key_block(&mut self, block: &DataBlock, key_indices: &[usize], num_rows: usize) {
        if self.dict_hash_bufs.len() < key_indices.len() {
            self.dict_hash_bufs.resize_with(key_indices.len(), Vec::new);
        }
        let mut has_dict_hashes = [false; 16];
        debug_assert!(key_indices.len() <= has_dict_hashes.len());

        // Pre-hash dictionary values once per block for any dictionary-encoded key column.
        for (pos, &col_idx) in key_indices.iter().enumerate() {
            let entry = block.get_by_offset(col_idx);
            if let Some((dict, _)) = extract_dict(entry)
                && dict.values.len() > 0
                && dict.values.len() <= num_rows
            {
                let buf = &mut self.dict_hash_bufs[pos];
                buf.resize(dict.values.len(), 0);
                group_hash_entry(&BlockEntry::from(dict.values.clone()), buf, true);
                has_dict_hashes[pos] = true;
            }
        }

        for start in (0..num_rows).step_by(HASH_CHUNK) {
            let end = (start + HASH_CHUNK).min(num_rows);
            let len = end - start;
            let hashes = &mut self.hash_buf[..len];
            hash_multi_key_slice(
                block,
                key_indices,
                &self.dict_hash_bufs,
                &has_dict_hashes,
                start,
                end,
                hashes,
            );
            for i in 0..len {
                let b = hash_to_bucket(self.hash_buf[i]);
                self.add_bucket(b, 1);
            }
        }
    }
}

/// Per-worker Pass-2 filter that drops every row whose key hash is not in the L1-resident
/// 8 KiB [`BucketSelection`] bitset.
pub struct BucketFilter {
    hash_buf: Vec<u64>,
    dict_hash_bufs: Vec<Vec<u64>>,
    dict_pick: Vec<u8>,
}

impl BucketFilter {
    pub fn new(num_keys: usize) -> Self {
        Self {
            hash_buf: vec![0u64; HASH_CHUNK],
            dict_hash_bufs: vec![Vec::new(); num_keys],
            dict_pick: Vec::new(),
        }
    }

    pub fn filter_block(
        &mut self,
        block: DataBlock,
        key_indices: &[usize],
        selection: &BucketSelection,
    ) -> Result<DataBlock> {
        GlobalIORuntime::debug_assert_not_on_io_runtime("adaptive top-k pass2 bucket filter");
        let num_rows = block.num_rows();
        if num_rows == 0 {
            return Ok(block);
        }
        debug_assert!(!key_indices.is_empty());

        if key_indices.len() == 1 {
            return self.filter_single_key(block, key_indices[0], selection);
        }
        self.filter_multi_key(block, key_indices, selection)
    }

    fn filter_single_key(
        &mut self,
        block: DataBlock,
        key_idx: usize,
        selection: &BucketSelection,
    ) -> Result<DataBlock> {
        let num_rows = block.num_rows();
        let entry = block.get_by_offset(key_idx);

        // 1. Constant column: O(1) whole-block accept or drop.
        if matches!(entry, BlockEntry::Const(..)) {
            let mut hash = [0u64; 1];
            group_hash_entry(&entry.slice(0..1), &mut hash, true);
            return if selection.contains_hash(hash[0]) {
                Ok(block)
            } else {
                Ok(block.slice(0..0))
            };
        }

        // 2. Single dictionary-encoded column: test dict values once, skip whole block if none match.
        if let Some((dict, validity)) = extract_dict(entry)
            && dict.values.len() <= num_rows
        {
            let dict_len = dict.values.len();
            let keep_null = selection.contains_hash(NULL_HASH_VAL);
            if dict_len == 0 {
                return if validity.is_some() && keep_null {
                    Ok(block)
                } else {
                    Ok(block.slice(0..0))
                };
            }
            let dict_hashes = &mut self.dict_hash_bufs[0];
            dict_hashes.resize(dict_len, 0);
            group_hash_entry(&BlockEntry::from(dict.values.clone()), dict_hashes, true);

            self.dict_pick.resize(dict_len, 0);
            let mut any_picked = false;
            let mut all_picked = true;
            for (p, &h) in self.dict_pick.iter_mut().zip(dict_hashes.iter()) {
                let keep = selection.contains_hash(h);
                *p = keep as u8;
                any_picked |= keep;
                all_picked &= keep;
            }
            match validity {
                None => {
                    if !any_picked {
                        return Ok(block.slice(0..0));
                    }
                    if all_picked {
                        return Ok(block);
                    }
                }
                Some(_) => {
                    if !any_picked && !keep_null {
                        return Ok(block.slice(0..0));
                    }
                    if all_picked && keep_null {
                        return Ok(block);
                    }
                }
            }

            let pick = &self.dict_pick;
            let bitmap = with_narrow_buffer!(&dict.keys, |keys| {
                let keys = keys.as_slice();
                match validity {
                    None => Bitmap::collect_bool(num_rows, |i| pick[keys[i] as usize] != 0),
                    Some(validity) => Bitmap::collect_bool(num_rows, |i| {
                        if validity.get_bit(i) {
                            pick[keys[i] as usize] != 0
                        } else {
                            keep_null
                        }
                    }),
                }
            });
            return block.filter_with_bitmap(&bitmap);
        }

        // 3. Single FOR-encoded or general column: chunked L1 hashing into packed bitmap.
        let mut bytes = Vec::with_capacity(num_rows.div_ceil(64) * 8);
        let mut kept = 0usize;
        let for_pair =
            extract_for(entry).filter(|(f, _)| !matches!(f.data_type(), DataType::Decimal(_)));
        for start in (0..num_rows).step_by(HASH_CHUNK) {
            let end = (start + HASH_CHUNK).min(num_rows);
            let len = end - start;
            let hashes = &mut self.hash_buf[..len];
            if let Some((for_col, validity)) = for_pair {
                hash_for_slice::<true>(for_col, validity, start, end, hashes);
            } else {
                group_hash_entry(&entry.slice(start..end), hashes, true);
            }
            pack_selection_bits(hashes, selection, &mut bytes, &mut kept);
        }
        apply_packed_filter(block, bytes, kept, num_rows)
    }

    fn filter_multi_key(
        &mut self,
        block: DataBlock,
        key_indices: &[usize],
        selection: &BucketSelection,
    ) -> Result<DataBlock> {
        let num_rows = block.num_rows();
        if self.dict_hash_bufs.len() < key_indices.len() {
            self.dict_hash_bufs.resize_with(key_indices.len(), Vec::new);
        }
        let mut has_dict_hashes = [false; 16];
        debug_assert!(key_indices.len() <= has_dict_hashes.len());

        for (pos, &col_idx) in key_indices.iter().enumerate() {
            let entry = block.get_by_offset(col_idx);
            if let Some((dict, _)) = extract_dict(entry)
                && dict.values.len() > 0
                && dict.values.len() <= num_rows
            {
                let buf = &mut self.dict_hash_bufs[pos];
                buf.resize(dict.values.len(), 0);
                group_hash_entry(&BlockEntry::from(dict.values.clone()), buf, true);
                has_dict_hashes[pos] = true;
            }
        }

        let mut bytes = Vec::with_capacity(num_rows.div_ceil(64) * 8);
        let mut kept = 0usize;
        for start in (0..num_rows).step_by(HASH_CHUNK) {
            let end = (start + HASH_CHUNK).min(num_rows);
            let len = end - start;
            let hashes = &mut self.hash_buf[..len];
            hash_multi_key_slice(
                &block,
                key_indices,
                &self.dict_hash_bufs,
                &has_dict_hashes,
                start,
                end,
                hashes,
            );
            pack_selection_bits(hashes, selection, &mut bytes, &mut kept);
        }
        apply_packed_filter(block, bytes, kept, num_rows)
    }
}

/// Filters a Pass-2 `AggregateFinal` output block to keep only rows with `COUNT(*) >= threshold`.
///
/// Any group with `COUNT(*) < threshold` cannot belong to the Top-K if Pass 2 settles, so
/// discarding them immediately bounds buffered Pass-2 rows to a few kilobytes.
pub fn filter_by_count_threshold(
    block: DataBlock,
    count_col_idx: usize,
    threshold: u64,
) -> Result<DataBlock> {
    GlobalIORuntime::debug_assert_not_on_io_runtime("adaptive top-k pass2 threshold filter");
    let num_rows = block.num_rows();
    if num_rows == 0 || threshold == 0 {
        return Ok(block);
    }
    let entry = block.get_by_offset(count_col_idx);
    if let BlockEntry::Const(scalar, _, _) = entry {
        let count = scalar
            .as_ref()
            .as_number()
            .and_then(|n| n.as_u_int64().copied())
            .ok_or_else(|| ErrorCode::Internal("Adaptive Top-K COUNT(*) column is not UInt64"))?;
        return if count >= threshold {
            Ok(block)
        } else {
            Ok(block.slice(0..0))
        };
    }
    let column = entry.to_column();
    let counts = UInt64Type::try_downcast_column(&column)
        .map_err(|_| ErrorCode::Internal("Adaptive Top-K COUNT(*) column is not UInt64"))?;
    let slice = counts.as_slice();
    let mut bytes = Vec::with_capacity(num_rows.div_ceil(64) * 8);
    let mut kept = 0usize;
    for chunk in slice.chunks(64) {
        let mut word = 0u64;
        for (bit, &c) in chunk.iter().enumerate() {
            word |= ((c >= threshold) as u64) << bit;
        }
        kept += word.count_ones() as usize;
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    apply_packed_filter(block, bytes, kept, num_rows)
}

#[inline]
fn pack_selection_bits(
    hashes: &[u64],
    selection: &BucketSelection,
    bytes: &mut Vec<u8>,
    kept: &mut usize,
) {
    for chunk in hashes.chunks(64) {
        let mut word = 0u64;
        for (bit, &h) in chunk.iter().enumerate() {
            word |= (selection.contains_hash(h) as u64) << bit;
        }
        *kept += word.count_ones() as usize;
        bytes.extend_from_slice(&word.to_le_bytes());
    }
}

fn apply_packed_filter(
    block: DataBlock,
    bytes: Vec<u8>,
    kept: usize,
    num_rows: usize,
) -> Result<DataBlock> {
    if kept == 0 {
        return Ok(block.slice(0..0));
    }
    if kept == num_rows {
        return Ok(block);
    }
    let bitmap = MutableBitmap::from_vec(bytes, num_rows).freeze();
    block.filter_with_bitmap(&bitmap)
}

fn extract_dict(entry: &BlockEntry) -> Option<(&DictColumn, Option<&Bitmap>)> {
    let BlockEntry::Column(column) = entry else {
        return None;
    };
    let (column, validity) = match column {
        Column::Nullable(nullable) => (nullable.column(), Some(nullable.validity())),
        column => (column, None),
    };
    let Column::Encoded(encoded) = column else {
        return None;
    };
    Some((encoded.as_dict()?, validity))
}

fn extract_for(entry: &BlockEntry) -> Option<(&ForColumn, Option<&Bitmap>)> {
    let BlockEntry::Column(column) = entry else {
        return None;
    };
    let (column, validity) = match column {
        Column::Nullable(nullable) => (nullable.column(), Some(nullable.validity())),
        column => (column, None),
    };
    let Column::Encoded(encoded) = column else {
        return None;
    };
    Some((encoded.as_for()?, validity))
}

fn hash_multi_key_slice(
    block: &DataBlock,
    key_indices: &[usize],
    dict_hash_bufs: &[Vec<u64>],
    has_dict_hashes: &[bool],
    start: usize,
    end: usize,
    hashes: &mut [u64],
) {
    for (pos, &col_idx) in key_indices.iter().enumerate() {
        let is_first = pos == 0;
        let entry = block.get_by_offset(col_idx);
        if has_dict_hashes[pos]
            && let Some((dict, validity)) = extract_dict(entry)
        {
            if is_first {
                hash_dict_slice::<true>(dict, validity, &dict_hash_bufs[pos], start, end, hashes);
            } else {
                hash_dict_slice::<false>(dict, validity, &dict_hash_bufs[pos], start, end, hashes);
            }
            continue;
        }
        if let Some((for_col, validity)) = extract_for(entry)
            && !matches!(for_col.data_type(), DataType::Decimal(_))
        {
            if is_first {
                hash_for_slice::<true>(for_col, validity, start, end, hashes);
            } else {
                hash_for_slice::<false>(for_col, validity, start, end, hashes);
            }
            continue;
        }
        group_hash_entry(&entry.slice(start..end), hashes, is_first);
    }
}

fn hash_dict_slice<const IS_FIRST: bool>(
    dict: &DictColumn,
    validity: Option<&Bitmap>,
    dict_hashes: &[u64],
    start: usize,
    end: usize,
    hashes: &mut [u64],
) {
    with_narrow_buffer!(&dict.keys, |keys| {
        let keys = &keys.as_slice()[start..end];
        match validity {
            None => {
                if IS_FIRST {
                    for (dst, &k) in hashes.iter_mut().zip(keys.iter()) {
                        *dst = dict_hashes[k as usize];
                    }
                } else {
                    for (dst, &k) in hashes.iter_mut().zip(keys.iter()) {
                        *dst = merge_hash(*dst, dict_hashes[k as usize]);
                    }
                }
            }
            Some(validity) => {
                let valid_slice = validity.clone().sliced(start, end - start);
                if IS_FIRST {
                    for ((dst, &k), valid) in
                        hashes.iter_mut().zip(keys.iter()).zip(valid_slice.iter())
                    {
                        *dst = if valid {
                            dict_hashes[k as usize]
                        } else {
                            NULL_HASH_VAL
                        };
                    }
                } else {
                    for ((dst, &k), valid) in
                        hashes.iter_mut().zip(keys.iter()).zip(valid_slice.iter())
                    {
                        let h = if valid {
                            dict_hashes[k as usize]
                        } else {
                            NULL_HASH_VAL
                        };
                        *dst = merge_hash(*dst, h);
                    }
                }
            }
        }
    });
}

fn hash_for_slice<const IS_FIRST: bool>(
    for_col: &ForColumn,
    validity: Option<&Bitmap>,
    start: usize,
    end: usize,
    hashes: &mut [u64],
) {
    let base = for_col.base();
    macro_rules! hash_for_typed {
        ($ty:ty) => {{
            let base_t = base as $ty;
            with_narrow_buffer!(for_col.deltas(), |deltas| {
                let deltas = &deltas.as_slice()[start..end];
                match validity {
                    None => {
                        if IS_FIRST {
                            for (dst, &d) in hashes.iter_mut().zip(deltas.iter()) {
                                *dst = mix_u64(base_t.wrapping_add(d as $ty) as u64);
                            }
                        } else {
                            for (dst, &d) in hashes.iter_mut().zip(deltas.iter()) {
                                let h = mix_u64(base_t.wrapping_add(d as $ty) as u64);
                                *dst = merge_hash(*dst, h);
                            }
                        }
                    }
                    Some(validity) => {
                        let valid_slice = validity.clone().sliced(start, end - start);
                        if IS_FIRST {
                            for ((dst, &d), valid) in
                                hashes.iter_mut().zip(deltas.iter()).zip(valid_slice.iter())
                            {
                                *dst = if valid {
                                    mix_u64(base_t.wrapping_add(d as $ty) as u64)
                                } else {
                                    NULL_HASH_VAL
                                };
                            }
                        } else {
                            for ((dst, &d), valid) in
                                hashes.iter_mut().zip(deltas.iter()).zip(valid_slice.iter())
                            {
                                let h = if valid {
                                    mix_u64(base_t.wrapping_add(d as $ty) as u64)
                                } else {
                                    NULL_HASH_VAL
                                };
                                *dst = merge_hash(*dst, h);
                            }
                        }
                    }
                }
            });
        }};
    }

    match for_col.data_type() {
        DataType::Number(NumberDataType::UInt8) => hash_for_typed!(u8),
        DataType::Number(NumberDataType::UInt16) => hash_for_typed!(u16),
        DataType::Number(NumberDataType::UInt32) => hash_for_typed!(u32),
        DataType::Number(NumberDataType::UInt64) => hash_for_typed!(u64),
        DataType::Number(NumberDataType::Int8) => hash_for_typed!(i8),
        DataType::Number(NumberDataType::Int16) => hash_for_typed!(i16),
        DataType::Number(NumberDataType::Int32) | DataType::Date => hash_for_typed!(i32),
        DataType::Number(NumberDataType::Int64) | DataType::Timestamp => hash_for_typed!(i64),
        _ => {
            let decoded = for_col.slice(start..end).decode();
            let col = match validity {
                None => decoded,
                Some(validity) => {
                    decoded.wrap_nullable(Some(validity.clone().sliced(start, end - start)))
                }
            };
            group_hash_entry(&BlockEntry::from(col), hashes, IS_FIRST);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_base::runtime::catch_unwind;
    use databend_common_expression::FromData;
    use databend_common_expression::ProjectedBlock;
    use databend_common_expression::Scalar;
    use databend_common_expression::aggregate::group_hash_entries;
    use databend_common_expression::types::DateType;
    use databend_common_expression::types::EncodedColumn;
    use databend_common_expression::types::Int8Type;
    use databend_common_expression::types::Int16Type;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NarrowBuffer;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::TimestampType;
    use databend_common_expression::types::UInt16Type;
    use databend_common_expression::types::UInt64Type;

    use super::*;

    fn encode_for_col(col: &Column) -> Column {
        Column::Encoded(Box::new(EncodedColumn::For(
            ForColumn::try_encode(col).expect("for encode"),
        )))
    }

    fn encode_dict_col(col: &Column) -> Column {
        Column::Encoded(Box::new(EncodedColumn::Dict(
            DictColumn::try_encode(col, 4096).expect("dict encode"),
        )))
    }

    /// Asserts that Pass 1 counts and Pass 2 filtered rows match the decoded reference
    /// bit-for-bit across plain, FOR-encoded, Dict-encoded, Const, and Nullable columns.
    #[test]
    fn encoded_fast_paths_match_decoded_group_hash() {
        let rows = HASH_CHUNK + 137;
        let validity: Bitmap = (0..rows).map(|i| i % 7 != 0).collect();

        let i8_col = Int8Type::from_data((0..rows).map(|i| ((i % 25) as i8) - 12));
        let i16_col = Int16Type::from_data((0..rows).map(|i| ((i % 50) as i16) - 25));
        let i32_col = Int32Type::from_data((0..rows).map(|i| 1_000_000 + ((i % 90) as i32) - 45));
        let i64_col = Int64Type::from_data((0..rows).map(|i| -5_000_000 + ((i % 70) as i64)));
        let u16_col = UInt16Type::from_data((0..rows).map(|i| 1000 + (i % 40) as u16));
        let u64_col = UInt64Type::from_data((0..rows).map(|i| 10_000_000 + (i % 60) as u64));
        let date_col = DateType::from_data((0..rows).map(|i| -20 + (i % 30) as i32));
        let ts_col = TimestampType::from_data((0..rows).map(|i| 1_700_000_000 + (i % 30) as i64));
        let str_col = StringType::from_data(
            (0..rows)
                .map(|i| format!("phrase_{}", i % 37))
                .collect::<Vec<_>>(),
        );

        let plain_cols = vec![
            BlockEntry::from(i8_col.clone()),
            BlockEntry::from(i16_col.clone().wrap_nullable(Some(validity.clone()))),
            BlockEntry::from(i32_col.clone()),
            BlockEntry::from(i64_col.clone().wrap_nullable(Some(validity.clone()))),
            BlockEntry::from(u16_col.clone()),
            BlockEntry::from(u64_col.clone()),
            BlockEntry::from(date_col.clone()),
            BlockEntry::from(ts_col.clone().wrap_nullable(Some(validity.clone()))),
            BlockEntry::from(str_col.clone()),
            BlockEntry::from(str_col.clone().wrap_nullable(Some(validity.clone()))),
            BlockEntry::new_const_column(DataType::String, Scalar::String("const".into()), rows),
        ];

        let encoded_cols = vec![
            BlockEntry::from(encode_dict_col(&i8_col)),
            BlockEntry::from(encode_for_col(&i16_col).wrap_nullable(Some(validity.clone()))),
            BlockEntry::from(encode_for_col(&i32_col)),
            BlockEntry::from(encode_for_col(&i64_col).wrap_nullable(Some(validity.clone()))),
            BlockEntry::from(encode_for_col(&u16_col)),
            BlockEntry::from(encode_for_col(&u64_col)),
            BlockEntry::from(encode_for_col(&date_col)),
            BlockEntry::from(encode_for_col(&ts_col).wrap_nullable(Some(validity.clone()))),
            BlockEntry::from(encode_dict_col(&str_col)),
            BlockEntry::from(encode_dict_col(&str_col).wrap_nullable(Some(validity.clone()))),
            BlockEntry::new_const_column(DataType::String, Scalar::String("const".into()), rows),
        ];

        let plain_block = DataBlock::new(plain_cols, rows);
        let encoded_block = DataBlock::new(encoded_cols, rows);

        let key_sets: Vec<Vec<usize>> = vec![
            vec![0],
            vec![1],
            vec![2],
            vec![3],
            vec![4],
            vec![5],
            vec![6],
            vec![7],
            vec![8],
            vec![9],
            vec![10],
            vec![2, 8],
            vec![3, 9],
            vec![1, 6, 9],
            vec![8, 3, 7, 10],
        ];

        for keys in key_sets {
            // Compute ground-truth bucket counts directly via group_hash_entries on plain block.
            let mut ref_hashes = vec![0u64; rows];
            group_hash_entries(
                ProjectedBlock::project(&keys, &plain_block),
                &mut ref_hashes,
            );
            let mut ref_counts = vec![0u64; NUM_BUCKETS];
            for &h in &ref_hashes {
                ref_counts[hash_to_bucket(h)] += 1;
            }

            // Verify Pass 1 counts on encoded block match ground truth identically.
            let shared = Arc::new(SharedBucketCounts::new());
            let mut counter = BucketCounter::new(shared.clone(), keys.len(), false);
            counter.add_block(&encoded_block, &keys).unwrap();
            counter.flush();
            assert_eq!(shared.total_rows(), rows as u64, "keys={keys:?}");
            assert_eq!(
                shared.snapshot(),
                ref_counts,
                "Pass 1 mismatch keys={keys:?}"
            );

            // Pick a subset of buckets and verify Pass 2 filtering matches ground truth row-for-row.
            let chosen_buckets: Vec<u16> = ref_counts
                .iter()
                .enumerate()
                .filter(|(idx, c)| **c > 0 && idx % 3 == 0)
                .map(|(idx, _)| idx as u16)
                .collect();
            let selection = BucketSelection::from_buckets(chosen_buckets, 1, 0);
            let expected_rows: usize = ref_hashes
                .iter()
                .filter(|&&h| selection.contains_hash(h))
                .count();

            let mut filter = BucketFilter::new(keys.len());
            let filtered = filter
                .filter_block(encoded_block.clone(), &keys, &selection)
                .unwrap();
            assert_eq!(
                filtered.num_rows(),
                expected_rows,
                "Pass 2 row count mismatch keys={keys:?}"
            );
        }
    }

    #[test]
    fn u16_overflow_flushes_accurately() {
        let shared = Arc::new(SharedBucketCounts::new());
        let mut counter = BucketCounter::new(shared.clone(), 1, false);
        let b1 = 42;
        let b2 = 9999;
        for _ in 0..70_000 {
            counter.add_bucket(b1, 1);
        }
        counter.add_bucket(b2, 50_000);
        counter.add_bucket(b2, 30_000);
        counter.add_bucket(b2, 65_536);
        counter.rows = 70_000 + 50_000 + 30_000 + 65_536;
        counter.flush();

        let snap = shared.snapshot();
        assert_eq!(snap[b1], 70_000);
        assert_eq!(snap[b2], 145_536);
        assert_eq!(snap[0], 0);
        assert_eq!(shared.total_rows(), 215_536);
    }

    #[test]
    fn choose_buckets_skewed_vs_uniform_vs_ties() {
        // 1. Empty -> BucketPlan::Empty.
        let zero = vec![0u64; NUM_BUCKETS];
        assert_eq!(
            choose_buckets_from_counts(&zero, 0, 10, false),
            BucketPlan::Empty
        );

        // 2. Uniform 100M-row table -> BucketPlan::Fallback immediately.
        let mut uniform = vec![1525u64; NUM_BUCKETS];
        for (i, c) in uniform.iter_mut().enumerate() {
            *c += (i % 150) as u64;
        }
        let total_uniform: u64 = uniform.iter().sum();
        assert_eq!(
            choose_buckets_from_counts(&uniform, total_uniform, 10, false),
            BucketPlan::Fallback
        );
        assert_eq!(
            choose_buckets_from_counts(&uniform, total_uniform, 10, true),
            BucketPlan::Fallback
        );

        // 2b. Uniform 1M unique keys (avg ~15.26/bucket) -> BucketPlan::Fallback.
        let mut uniform_1m = vec![0u64; NUM_BUCKETS];
        for i in 0..1_000_000_u64 {
            uniform_1m[hash_to_bucket(mix_u64(i))] += 1;
        }
        assert_eq!(
            choose_buckets_from_counts(&uniform_1m, 1_000_000, 3, true),
            BucketPlan::Fallback
        );
        assert_eq!(
            choose_buckets_from_counts(&uniform_1m, 1_000_000, 10, false),
            BucketPlan::Fallback
        );

        // 3. Skewed 100M-row table with 10 heavy hitters -> picks tight prefix (~40 buckets).
        let mut skewed = vec![1500u64; NUM_BUCKETS];
        for c in &mut skewed[..10] {
            *c += 50_000;
        }
        let total_skewed: u64 = skewed.iter().sum();
        let BucketPlan::Selected(sel) = choose_buckets_from_counts(&skewed, total_skewed, 10, true)
        else {
            panic!("expected Selected for skewed distribution");
        };
        assert!(sel.selected_buckets <= 64);
        assert_eq!(sel.outside, 1500);
        for b in 0..10 {
            assert!(sel.contains_bucket(b));
        }

        // 4. Tie-breaking threshold: secondary sort requires strict `>`, primary-only allows `>=`.
        assert_eq!(sel.settle_threshold(false), 1500);
        assert_eq!(sel.settle_threshold(true), 1501);

        // 5. All buckets tied at 200 with secondary sort -> mathematically impossible -> Fallback.
        let tied = vec![200u64; NUM_BUCKETS];
        let total_tied: u64 = tied.iter().sum();
        assert_eq!(
            choose_buckets_from_counts(&tied, total_tied, 10, true),
            BucketPlan::Fallback
        );

        // 6. Super-hot bucket + plateau of 60 medium buckets (limit = 7):
        // must widen past m=28 (where outside=750) to m=64 (where outside=2).
        let mut plateau = vec![1u64; NUM_BUCKETS];
        plateau[0] = 10_000;
        plateau[1] = 7_500;
        plateau[2] = 7_500;
        plateau[3..63].fill(750);
        let total_plateau: u64 = plateau.iter().sum();
        let BucketPlan::Selected(sel_plateau) =
            choose_buckets_from_counts(&plateau, total_plateau, 7, false)
        else {
            panic!("expected Selected for super-hot + plateau distribution");
        };
        assert!(sel_plateau.selected_buckets >= 63);
        assert!(sel_plateau.outside < 750);

        // 7. Fewer non-empty buckets than the smallest candidate prefix.
        let few = |values: &[u64]| {
            let mut counts = vec![0u64; NUM_BUCKETS];
            counts[..values.len()].copy_from_slice(values);
            counts
        };
        let skewed = few(&[5000, 4000, 10, 10, 9]);
        let tied = few(&[20_000; 5]);
        for has_secondary_sort in [false, true] {
            let BucketPlan::Selected(sel) =
                choose_buckets_from_counts(&skewed, 9029, 2, has_secondary_sort)
            else {
                panic!("expected Selected for 5 skewed buckets");
            };
            assert_eq!((sel.selected_buckets, sel.outside), (4, 9));
            assert!(sel.contains_bucket(0) && sel.contains_bucket(1));
        }
        assert!(matches!(
            choose_buckets_from_counts(&tied, 100_000, 2, false),
            BucketPlan::Selected(sel) if sel.outside == 20_000
        ));
        assert_eq!(
            choose_buckets_from_counts(&tied, 100_000, 2, true),
            BucketPlan::Fallback
        );
        for buckets in 1..=18 {
            let counts = few(&vec![100; buckets]);
            for limit in 1..=buckets {
                for has_secondary_sort in [false, true] {
                    choose_buckets_from_counts(
                        &counts,
                        100 * buckets as u64,
                        limit,
                        has_secondary_sort,
                    );
                }
            }
        }
    }

    /// `DictColumn` only debug-asserts its keys, so a corrupt one must panic, not read or write
    /// out of bounds.
    #[test]
    fn out_of_range_dict_key_panics() {
        let rows = 4;
        let corrupt = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn {
            keys: NarrowBuffer::U8(vec![0u8, 1, 200, 0].into()),
            values: StringType::from_data(vec!["a", "b"]),
        })));
        let validity: Bitmap = (0..rows).map(|i| i != 0).collect();
        let mut hash = [0u64; 1];
        group_hash_entry(
            &BlockEntry::from(StringType::from_data(vec!["a"])),
            &mut hash,
            true,
        );
        // Keeps one of the two values, so the filter has to look at every key.
        let selection =
            BucketSelection::from_buckets([hash_to_bucket(hash[0]) as u16], 1, rows as u64);

        for dict in [corrupt.clone(), corrupt.wrap_nullable(Some(validity))] {
            let block = DataBlock::new_from_columns(vec![
                dict,
                Int32Type::from_data((0..rows).collect::<Vec<_>>()),
            ]);
            for keys in [vec![0], vec![0, 1], vec![1, 0]] {
                let count = catch_unwind(|| {
                    BucketCounter::new(Arc::new(SharedBucketCounts::new()), keys.len(), false)
                        .add_block(&block, &keys)
                });
                assert!(count.is_err(), "pass 1 keys={keys:?}");
                let filter = catch_unwind(|| {
                    BucketFilter::new(keys.len()).filter_block(block.clone(), &keys, &selection)
                });
                assert!(filter.is_err(), "pass 2 keys={keys:?}");
            }
        }
    }

    #[test]
    fn early_abort_detects_unique_and_keeps_skewed() {
        // 65536 unique rows -> avg=1.0, expected occupied ~41426, max ~9 -> abort.
        assert!(is_flat_unique_sample(65_536, 41_400, 10));
        // 131072 unique rows -> avg=2.0, expected occupied ~56666, max ~12 -> abort.
        assert!(is_flat_unique_sample(131_072, 56_500, 12));
        // Heavy key with 50 hits -> keep running.
        assert!(!is_flat_unique_sample(65_536, 41_400, 50));
        // Low-cardinality / repeated keys (occupied 20000 < 37525) -> keep running.
        assert!(!is_flat_unique_sample(65_536, 20_000, 10));
        // Below minimum sample size -> never abort.
        assert!(!is_flat_unique_sample(50_000, 35_000, 5));
    }

    #[test]
    fn filter_by_count_threshold_keeps_exact_boundary() {
        let block = DataBlock::new_from_columns(vec![
            UInt64Type::from_data(vec![10, 100, 99, 101, 100]),
            Int64Type::from_data(vec![1, 2, 3, 4, 5]),
        ]);
        // Without secondary sort: threshold == outside (100) keeps counts >= 100.
        let kept = filter_by_count_threshold(block.clone(), 0, 100).unwrap();
        assert_eq!(kept.num_rows(), 3);
        // With secondary sort: threshold == outside + 1 (101) keeps only counts > 100.
        let kept_strict = filter_by_count_threshold(block, 0, 101).unwrap();
        assert_eq!(kept_strict.num_rows(), 1);
    }

    #[test]
    fn end_to_end_two_pass_certificate_is_always_exact() {
        // Randomized check over single- and multi-key data with NULLs, ties, and skew.
        let mut rng = 0x1234_5678_9abc_def0_u64;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            rng
        };

        let mut settled_count = 0usize;
        let mut fallback_count = 0usize;
        for trial in 0..40 {
            let rows = 10_000;
            let mode = trial % 3;
            let mut k1_vals = Vec::with_capacity(rows);
            let mut k2_vals = Vec::with_capacity(rows);
            let mut k2_valid = Vec::with_capacity(rows);
            let mut exact_freq: HashMap<(i32, Option<String>), u64> = HashMap::new();

            for row_idx in 0..rows {
                let r = next() >> 32;
                let (a, b) = if mode == 0 && r % 5 == 0 {
                    let hot = (r % 8) as i32;
                    (hot, (hot != 0).then(|| format!("h{hot}")))
                } else if mode == 2 {
                    // Purely unique keys: every group has count 1 (forces fallback).
                    (row_idx as i32, Some(format!("u{row_idx}")))
                } else {
                    let a = (r % 1000) as i32;
                    let b = ((r >> 10) % 20 != 0).then(|| format!("s{}", (r >> 5) % 500));
                    (a, b)
                };
                *exact_freq.entry((a, b.clone())).or_default() += 1;
                k1_vals.push(a);
                k2_valid.push(b.is_some());
                k2_vals.push(b.unwrap_or_default());
            }

            let block = DataBlock::new(
                vec![
                    BlockEntry::from(Int32Type::from_data(k1_vals)),
                    BlockEntry::from(StringType::from_data_with_validity(k2_vals, k2_valid)),
                ],
                rows,
            );
            let shared = Arc::new(SharedBucketCounts::new());
            let mut counter = BucketCounter::new(shared.clone(), 2, false);
            counter.add_block(&block, &[0, 1]).unwrap();
            counter.flush();

            for (limit, has_secondary) in [(5, false), (5, true), (12, true)] {
                match shared.choose_buckets(limit, has_secondary) {
                    BucketPlan::Empty => unreachable!(),
                    BucketPlan::Fallback => fallback_count += 1,
                    BucketPlan::Selected(sel) => {
                        let mut filter = BucketFilter::new(2);
                        let filtered = filter.filter_block(block.clone(), &[0, 1], &sel).unwrap();
                        let mut pass2_freq: HashMap<(i32, Option<String>), u64> = HashMap::new();
                        let c0 = filtered.get_by_offset(0).to_column();
                        let c1 = filtered.get_by_offset(1).to_column();
                        for r in 0..filtered.num_rows() {
                            let a = c0
                                .index(r)
                                .unwrap()
                                .as_number()
                                .unwrap()
                                .as_int32()
                                .copied()
                                .unwrap();
                            let b = match c1.index(r).unwrap() {
                                databend_common_expression::ScalarRef::Null => None,
                                databend_common_expression::ScalarRef::String(s) => {
                                    Some(s.to_owned())
                                }
                                _ => unreachable!(),
                            };
                            *pass2_freq.entry((a, b)).or_default() += 1;
                        }
                        // Every group in selected buckets must have its 100% exact count.
                        for (k, &c) in &pass2_freq {
                            assert_eq!(exact_freq.get(k), Some(&c));
                        }
                        let threshold = sel.settle_threshold(has_secondary);
                        let kept: Vec<_> = pass2_freq
                            .iter()
                            .filter(|&(_, &c)| c >= threshold)
                            .collect();
                        if kept.len() >= limit {
                            settled_count += 1;
                            let mut true_sorted: Vec<_> = exact_freq.values().copied().collect();
                            true_sorted.sort_unstable_by(|a, b| b.cmp(a));
                            let true_kth = true_sorted[limit - 1];
                            let mut got_sorted: Vec<_> = kept.iter().map(|&(_, &c)| c).collect();
                            got_sorted.sort_unstable_by(|a, b| b.cmp(a));
                            assert_eq!(&got_sorted[..limit], &true_sorted[..limit]);
                            if has_secondary {
                                // Every group tied at or above true_kth must be present.
                                for (k, &c) in &exact_freq {
                                    if c >= true_kth {
                                        assert_eq!(pass2_freq.get(k), Some(&c));
                                    }
                                }
                            }
                        } else {
                            fallback_count += 1;
                        }
                    }
                }
            }
        }
        assert!(settled_count > 0);
        assert!(fallback_count > 0);
    }
}
