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

use std::intrinsics::prefetch_read_data;

use databend_common_column::bitmap::Bitmap;

/// Hash join early filtering:
/// Each bucket is a `u64`: the lower 48 bits store the head `RawEntry` pointer and the upper
/// 16 bits store a 2-bit split Bloom tag (one bit in bits `48..55` from `hash & 7`, one bit in
/// bits `56..63` from `(hash >> 3) & 7`).
///
/// Testing `(header & tag(hash)) == tag(hash)` rejects both empty buckets (`header == 0`) and
/// ~98.4% of single-entry hash bucket collisions without dereferencing `RawEntry` in DRAM.
pub const POINTER_BITS_SIZE: u64 = 48;
pub const POINTER_MASK: u64 = (1 << POINTER_BITS_SIZE) - 1;
pub const TAG_MASK: u64 = !POINTER_MASK;

/// Number of low hash bits consumed by the 2-bit split 16-bit header Bloom tag.
///
/// The bucket index is the top bits of the hash. With the 32-bit SSE4.2 CRC hash it overlaps the
/// tag bits above 2^26 buckets (more than 2^25, ~33M, build rows), and each further doubling
/// halves the distinct tags inside a bucket. Remixing the hash cannot win them back: from 2^26
/// buckets on, the tag already covers every hash bit the bucket index leaves out, so it tells
/// apart all distinct hashes of a bucket.
pub(crate) const TAG_HASH_BITS: u32 = 6;
pub(crate) const TAG_HASH_MASK: u64 = (1 << TAG_HASH_BITS) - 1;

/// Look ahead this many rows for random bucket loads during probe when the bucket array spills L2.
const BUCKET_PREFETCH_DISTANCE: usize = 32;

/// Look ahead this many rows for bucket writes during build and entry reads during probe.
pub(crate) const PREFETCH_DISTANCE: usize = 16;
pub(crate) const PREFETCH_MIN_BYTES: usize = 1 << 20;

#[inline]
pub(crate) fn should_prefetch(bucket_count: usize) -> bool {
    bucket_count >= PREFETCH_MIN_BYTES / size_of::<u64>()
}

/// Generate a 2-bit split Bloom tag in bits `48..63` from the low 6 bits of `bits`.
#[inline(always)]
pub(crate) fn tag_from_bits(bits: u64) -> u64 {
    ((1u64 << (bits & 7)) | (0x100u64 << ((bits >> 3) & 7))) << POINTER_BITS_SIZE
}

/// Generate a 2-bit split Bloom tag in bits `48..63` from `hash`.
#[inline(always)]
pub fn tag(hash: u64) -> u64 {
    tag_from_bits(hash)
}

/// Encode `ptr` and the 16-bit Bloom tag of `hash` into a bucket header.
#[inline(always)]
pub fn new_header(ptr: u64, hash: u64) -> u64 {
    debug_assert_eq!(ptr & TAG_MASK, 0);
    ptr | tag(hash)
}

/// Combine the tags of `new_header` and `old_header` while keeping `new_header`'s pointer.
#[inline(always)]
pub fn combine_header(new_header: u64, old_header: u64) -> u64 {
    new_header | (old_header & TAG_MASK)
}

/// Strip the upper 16-bit Bloom tag from a bucket header, returning the 48-bit entry pointer.
#[inline(always)]
pub fn remove_header_tag(old_header: u64) -> u64 {
    old_header & POINTER_MASK
}

/// Check whether `header` may contain a key with `hash`.
/// Always returns `false` when `header == 0` because `tag(hash)` has two bits set in `48..63`.
#[inline(always)]
pub fn early_filtering(header: u64, hash: u64) -> bool {
    let t = tag(hash);
    (header & t) == t
}

/// Prefetch the entry at `ptr`, if non-null.
#[inline(always)]
pub(crate) fn prefetch_entry(ptr: u64) {
    if ptr != 0 {
        prefetch_read_data::<_, 3>(ptr as *const u8);
    }
}

/// Prefetch a known non-null entry pointer without a null-check branch.
#[inline(always)]
pub(crate) fn prefetch_entry_non_null(ptr: u64) {
    debug_assert_ne!(ptr, 0);
    prefetch_read_data::<_, 3>(ptr as *const u8);
}

#[inline(always)]
fn bucket_index(hash: u64, hash_shift: usize, bucket_mask: usize) -> usize {
    ((hash >> hash_shift) as usize) & bucket_mask
}

/// Probe `pointers` using `hashes`, filtering with the 16-bit Bloom tag and rewriting `hashes`
/// in-place to entry pointers (`0` on miss or NULL).
pub(crate) fn probe_buckets(
    pointers: &[u64],
    hash_shift: usize,
    hashes: &mut [u64],
    bitmap: Option<Bitmap>,
) -> usize {
    let mut valids = None;
    if let Some(bitmap) = bitmap {
        if bitmap.null_count() == bitmap.len() {
            hashes.fill(0);
            return 0;
        } else if bitmap.null_count() > 0 {
            valids = Some(bitmap);
        }
    }

    let prefetch = should_prefetch(pointers.len()) && hashes.len() > BUCKET_PREFETCH_DISTANCE;
    match (valids, prefetch) {
        (None, true) => probe_buckets_no_nulls::<true>(pointers, hash_shift, hashes),
        (None, false) => probe_buckets_no_nulls::<false>(pointers, hash_shift, hashes),
        (Some(valids), true) => {
            probe_buckets_with_nulls::<true>(pointers, hash_shift, hashes, &valids)
        }
        (Some(valids), false) => {
            probe_buckets_with_nulls::<false>(pointers, hash_shift, hashes, &valids)
        }
    }
}

fn probe_buckets_no_nulls<const PREFETCH: bool>(
    pointers: &[u64],
    hash_shift: usize,
    hashes: &mut [u64],
) -> usize {
    debug_assert!(pointers.len().is_power_of_two());
    let bucket_mask = pointers.len() - 1;
    let ptrs = pointers.as_ptr();
    let len = hashes.len();
    let mut count = 0usize;

    if PREFETCH {
        for &h in &hashes[..BUCKET_PREFETCH_DISTANCE] {
            let idx = bucket_index(h, hash_shift, bucket_mask);
            // SAFETY: `idx <= bucket_mask < pointers.len()`.
            unsafe { prefetch_read_data::<_, 3>(ptrs.add(idx)) };
        }
        let main_len = len - BUCKET_PREFETCH_DISTANCE;
        for i in 0..main_len {
            // SAFETY: `i + BUCKET_PREFETCH_DISTANCE < len`, and `bucket_index` is masked to `< pointers.len()`.
            unsafe {
                let ahead = *hashes.get_unchecked(i + BUCKET_PREFETCH_DISTANCE);
                prefetch_read_data::<_, 3>(ptrs.add(bucket_index(ahead, hash_shift, bucket_mask)));

                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                count += hit as usize;
            }
        }
        for i in main_len..len {
            // SAFETY: `i < len`, and `bucket_index` is masked to `< pointers.len()`.
            unsafe {
                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                count += hit as usize;
            }
        }
    } else {
        for i in 0..len {
            // SAFETY: `i < len`, and `bucket_index` is masked to `< pointers.len()`.
            unsafe {
                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                count += hit as usize;
            }
        }
    }

    count
}

fn probe_buckets_with_nulls<const PREFETCH: bool>(
    pointers: &[u64],
    hash_shift: usize,
    hashes: &mut [u64],
    valids: &Bitmap,
) -> usize {
    debug_assert!(pointers.len().is_power_of_two());
    debug_assert_eq!(valids.len(), hashes.len());
    let bucket_mask = pointers.len() - 1;
    let ptrs = pointers.as_ptr();
    let len = hashes.len();
    let mut count = 0usize;

    if PREFETCH {
        for &h in &hashes[..BUCKET_PREFETCH_DISTANCE] {
            let idx = bucket_index(h, hash_shift, bucket_mask);
            // SAFETY: `idx <= bucket_mask < pointers.len()`.
            unsafe { prefetch_read_data::<_, 3>(ptrs.add(idx)) };
        }
    }

    for i in 0..len {
        if PREFETCH && i + BUCKET_PREFETCH_DISTANCE < len {
            // SAFETY: `i + BUCKET_PREFETCH_DISTANCE < len`, and `bucket_index` is masked to `< pointers.len()`.
            unsafe {
                let ahead = *hashes.get_unchecked(i + BUCKET_PREFETCH_DISTANCE);
                prefetch_read_data::<_, 3>(ptrs.add(bucket_index(ahead, hash_shift, bucket_mask)));
            }
        }
        // SAFETY: `i < len == valids.len()`, and `bucket_index` is masked to `< pointers.len()`.
        unsafe {
            if valids.get_bit_unchecked(i) {
                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                count += hit as usize;
            } else {
                *hashes.get_unchecked_mut(i) = 0;
            }
        }
    }

    count
}

/// Probe `pointers` with the 16-bit Bloom tag, compacting matched row indices into
/// `matched_selection` and unmatched/NULL row indices into `unmatched_selection`.
pub(crate) fn early_filtering_probe_buckets(
    pointers: &[u64],
    hash_shift: usize,
    hashes: &mut [u64],
    bitmap: Option<Bitmap>,
    matched_selection: &mut Vec<u32>,
    unmatched_selection: &mut Vec<u32>,
) -> (usize, usize) {
    let mut valids = None;
    if let Some(bitmap) = bitmap {
        if bitmap.null_count() == bitmap.len() {
            unmatched_selection.extend(0..hashes.len() as u32);
            return (matched_selection.len(), unmatched_selection.len());
        } else if bitmap.null_count() > 0 {
            valids = Some(bitmap);
        }
    }

    matched_selection.reserve(hashes.len());
    unmatched_selection.reserve(hashes.len());

    let prefetch = should_prefetch(pointers.len()) && hashes.len() > BUCKET_PREFETCH_DISTANCE;
    match (valids, prefetch) {
        (None, true) => early_filtering_probe_no_nulls::<true>(
            pointers,
            hash_shift,
            hashes,
            matched_selection,
            unmatched_selection,
        ),
        (None, false) => early_filtering_probe_no_nulls::<false>(
            pointers,
            hash_shift,
            hashes,
            matched_selection,
            unmatched_selection,
        ),
        (Some(valids), true) => early_filtering_probe_with_nulls::<true>(
            pointers,
            hash_shift,
            hashes,
            &valids,
            matched_selection,
            unmatched_selection,
        ),
        (Some(valids), false) => early_filtering_probe_with_nulls::<false>(
            pointers,
            hash_shift,
            hashes,
            &valids,
            matched_selection,
            unmatched_selection,
        ),
    }

    (matched_selection.len(), unmatched_selection.len())
}

fn early_filtering_probe_no_nulls<const PREFETCH: bool>(
    pointers: &[u64],
    hash_shift: usize,
    hashes: &mut [u64],
    matched_selection: &mut Vec<u32>,
    unmatched_selection: &mut Vec<u32>,
) {
    debug_assert!(pointers.len().is_power_of_two());
    let len = hashes.len();
    debug_assert!(matched_selection.capacity() >= matched_selection.len() + len);
    debug_assert!(unmatched_selection.capacity() >= unmatched_selection.len() + len);

    let bucket_mask = pointers.len() - 1;
    let ptrs = pointers.as_ptr();
    let matched_ptr = matched_selection.as_mut_ptr();
    let unmatched_ptr = unmatched_selection.as_mut_ptr();
    let mut matched_len = matched_selection.len();
    let mut unmatched_len = unmatched_selection.len();

    if PREFETCH {
        for &h in &hashes[..BUCKET_PREFETCH_DISTANCE] {
            let idx = bucket_index(h, hash_shift, bucket_mask);
            // SAFETY: `idx <= bucket_mask < pointers.len()`.
            unsafe { prefetch_read_data::<_, 3>(ptrs.add(idx)) };
        }
        let main_len = len - BUCKET_PREFETCH_DISTANCE;
        for i in 0..main_len {
            // SAFETY: `matched_len < init_m + len <= matched_selection.capacity()`,
            // `unmatched_len < init_u + len <= unmatched_selection.capacity()`,
            // `i + BUCKET_PREFETCH_DISTANCE < len`, and `bucket_index < pointers.len()`.
            unsafe {
                let ahead = *hashes.get_unchecked(i + BUCKET_PREFETCH_DISTANCE);
                prefetch_read_data::<_, 3>(ptrs.add(bucket_index(ahead, hash_shift, bucket_mask)));

                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                *matched_ptr.add(matched_len) = i as u32;
                matched_len += hit as usize;
                *unmatched_ptr.add(unmatched_len) = i as u32;
                unmatched_len += (!hit) as usize;
            }
        }
        for i in main_len..len {
            // SAFETY: same capacity and index bounds as above.
            unsafe {
                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                *matched_ptr.add(matched_len) = i as u32;
                matched_len += hit as usize;
                *unmatched_ptr.add(unmatched_len) = i as u32;
                unmatched_len += (!hit) as usize;
            }
        }
    } else {
        for i in 0..len {
            // SAFETY: same capacity and index bounds as above.
            unsafe {
                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                *matched_ptr.add(matched_len) = i as u32;
                matched_len += hit as usize;
                *unmatched_ptr.add(unmatched_len) = i as u32;
                unmatched_len += (!hit) as usize;
            }
        }
    }

    // SAFETY: `matched_len` and `unmatched_len` elements have been initialized within reserved capacity.
    unsafe {
        matched_selection.set_len(matched_len);
        unmatched_selection.set_len(unmatched_len);
    }
}

fn early_filtering_probe_with_nulls<const PREFETCH: bool>(
    pointers: &[u64],
    hash_shift: usize,
    hashes: &mut [u64],
    valids: &Bitmap,
    matched_selection: &mut Vec<u32>,
    unmatched_selection: &mut Vec<u32>,
) {
    debug_assert!(pointers.len().is_power_of_two());
    debug_assert_eq!(valids.len(), hashes.len());
    let len = hashes.len();
    debug_assert!(matched_selection.capacity() >= matched_selection.len() + len);
    debug_assert!(unmatched_selection.capacity() >= unmatched_selection.len() + len);

    let bucket_mask = pointers.len() - 1;
    let ptrs = pointers.as_ptr();
    let matched_ptr = matched_selection.as_mut_ptr();
    let unmatched_ptr = unmatched_selection.as_mut_ptr();
    let mut matched_len = matched_selection.len();
    let mut unmatched_len = unmatched_selection.len();

    if PREFETCH {
        for &h in &hashes[..BUCKET_PREFETCH_DISTANCE] {
            let idx = bucket_index(h, hash_shift, bucket_mask);
            // SAFETY: `idx <= bucket_mask < pointers.len()`.
            unsafe { prefetch_read_data::<_, 3>(ptrs.add(idx)) };
        }
    }

    for i in 0..len {
        if PREFETCH && i + BUCKET_PREFETCH_DISTANCE < len {
            // SAFETY: `i + BUCKET_PREFETCH_DISTANCE < len`, and `bucket_index` is masked to `< pointers.len()`.
            unsafe {
                let ahead = *hashes.get_unchecked(i + BUCKET_PREFETCH_DISTANCE);
                prefetch_read_data::<_, 3>(ptrs.add(bucket_index(ahead, hash_shift, bucket_mask)));
            }
        }
        // SAFETY: `i < len == valids.len()`, selection pointers are within reserved capacity.
        unsafe {
            let hit = if valids.get_bit_unchecked(i) {
                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                hit
            } else {
                *hashes.get_unchecked_mut(i) = 0;
                false
            };
            *matched_ptr.add(matched_len) = i as u32;
            matched_len += hit as usize;
            *unmatched_ptr.add(unmatched_len) = i as u32;
            unmatched_len += (!hit) as usize;
        }
    }

    // SAFETY: `matched_len` and `unmatched_len` elements have been initialized within reserved capacity.
    unsafe {
        matched_selection.set_len(matched_len);
        unmatched_selection.set_len(unmatched_len);
    }
}

/// Probe `pointers` with the 16-bit Bloom tag and compact matched row indices into `selection`.
pub(crate) fn early_filtering_matched_probe_buckets(
    pointers: &[u64],
    hash_shift: usize,
    hashes: &mut [u64],
    bitmap: Option<Bitmap>,
    selection: &mut Vec<u32>,
) -> usize {
    let mut valids = None;
    if let Some(bitmap) = bitmap {
        if bitmap.null_count() == bitmap.len() {
            return selection.len();
        } else if bitmap.null_count() > 0 {
            valids = Some(bitmap);
        }
    }

    selection.reserve(hashes.len());

    let prefetch = should_prefetch(pointers.len()) && hashes.len() > BUCKET_PREFETCH_DISTANCE;
    match (valids, prefetch) {
        (None, true) => {
            early_filtering_matched_no_nulls::<true>(pointers, hash_shift, hashes, selection)
        }
        (None, false) => {
            early_filtering_matched_no_nulls::<false>(pointers, hash_shift, hashes, selection)
        }
        (Some(valids), true) => early_filtering_matched_with_nulls::<true>(
            pointers, hash_shift, hashes, &valids, selection,
        ),
        (Some(valids), false) => early_filtering_matched_with_nulls::<false>(
            pointers, hash_shift, hashes, &valids, selection,
        ),
    }

    selection.len()
}

fn early_filtering_matched_no_nulls<const PREFETCH: bool>(
    pointers: &[u64],
    hash_shift: usize,
    hashes: &mut [u64],
    selection: &mut Vec<u32>,
) {
    debug_assert!(pointers.len().is_power_of_two());
    let len = hashes.len();
    debug_assert!(selection.capacity() >= selection.len() + len);

    let bucket_mask = pointers.len() - 1;
    let ptrs = pointers.as_ptr();
    let out_ptr = selection.as_mut_ptr();
    let mut out_len = selection.len();

    if PREFETCH {
        for &h in &hashes[..BUCKET_PREFETCH_DISTANCE] {
            let idx = bucket_index(h, hash_shift, bucket_mask);
            // SAFETY: `idx <= bucket_mask < pointers.len()`.
            unsafe { prefetch_read_data::<_, 3>(ptrs.add(idx)) };
        }
        let main_len = len - BUCKET_PREFETCH_DISTANCE;
        for i in 0..main_len {
            // SAFETY: `out_len < init_len + len <= selection.capacity()`,
            // `i + BUCKET_PREFETCH_DISTANCE < len`, and `bucket_index < pointers.len()`.
            unsafe {
                let ahead = *hashes.get_unchecked(i + BUCKET_PREFETCH_DISTANCE);
                prefetch_read_data::<_, 3>(ptrs.add(bucket_index(ahead, hash_shift, bucket_mask)));

                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                *out_ptr.add(out_len) = i as u32;
                out_len += hit as usize;
            }
        }
        for i in main_len..len {
            // SAFETY: same capacity and index bounds as above.
            unsafe {
                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                *out_ptr.add(out_len) = i as u32;
                out_len += hit as usize;
            }
        }
    } else {
        for i in 0..len {
            // SAFETY: same capacity and index bounds as above.
            unsafe {
                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                *out_ptr.add(out_len) = i as u32;
                out_len += hit as usize;
            }
        }
    }

    // SAFETY: `out_len` elements have been initialized within reserved capacity.
    unsafe { selection.set_len(out_len) };
}

fn early_filtering_matched_with_nulls<const PREFETCH: bool>(
    pointers: &[u64],
    hash_shift: usize,
    hashes: &mut [u64],
    valids: &Bitmap,
    selection: &mut Vec<u32>,
) {
    debug_assert!(pointers.len().is_power_of_two());
    debug_assert_eq!(valids.len(), hashes.len());
    let len = hashes.len();
    debug_assert!(selection.capacity() >= selection.len() + len);

    let bucket_mask = pointers.len() - 1;
    let ptrs = pointers.as_ptr();
    let out_ptr = selection.as_mut_ptr();
    let mut out_len = selection.len();

    if PREFETCH {
        for &h in &hashes[..BUCKET_PREFETCH_DISTANCE] {
            let idx = bucket_index(h, hash_shift, bucket_mask);
            // SAFETY: `idx <= bucket_mask < pointers.len()`.
            unsafe { prefetch_read_data::<_, 3>(ptrs.add(idx)) };
        }
    }

    for i in 0..len {
        if PREFETCH && i + BUCKET_PREFETCH_DISTANCE < len {
            // SAFETY: `i + BUCKET_PREFETCH_DISTANCE < len`, and `bucket_index` is masked to `< pointers.len()`.
            unsafe {
                let ahead = *hashes.get_unchecked(i + BUCKET_PREFETCH_DISTANCE);
                prefetch_read_data::<_, 3>(ptrs.add(bucket_index(ahead, hash_shift, bucket_mask)));
            }
        }
        // SAFETY: `i < len == valids.len()`, `out_len` is within reserved capacity.
        unsafe {
            let hit = if valids.get_bit_unchecked(i) {
                let h = *hashes.get_unchecked(i);
                let header = *ptrs.add(bucket_index(h, hash_shift, bucket_mask));
                let hit = early_filtering(header, h);
                *hashes.get_unchecked_mut(i) = if hit { remove_header_tag(header) } else { 0 };
                hit
            } else {
                *hashes.get_unchecked_mut(i) = 0;
                false
            };
            *out_ptr.add(out_len) = i as u32;
            out_len += hit as usize;
        }
    }

    // SAFETY: `out_len` elements have been initialized within reserved capacity.
    unsafe { selection.set_len(out_len) };
}
