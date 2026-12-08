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

// Portions of this code are derived from Apache Arrow Parquet
// (https://github.com/apache/arrow-rs)
// Copyright Apache Software Foundation, licensed under Apache License 2.0

//! Bloom filter implementation specific to Parquet, as described
//! in the [spec][parquet-bf-spec].
//!
//! # Bloom Filter Size
//!
//! Parquet uses the [Split Block Bloom Filter][sbbf-paper] (SBBF) as its bloom filter
//! implementation. For each column upon which bloom filters are enabled, the offset and length of an SBBF
//! is stored in  the metadata for each row group in the parquet file. The size of each filter is
//! initialized using a calculation based on the desired number of distinct values (NDV) and false
//! positive probability (FPP). The FPP for a SBBF can be approximated as<sup>[1][bf-formulae]</sup>:
//!
//! ```text
//! f = (1 - e^(-k * n / m))^k
//! ```
//!
//! Where, `f` is the FPP, `k` the number of hash functions, `n` the NDV, and `m` the total number
//! of bits in the bloom filter. This can be re-arranged to determine the total number of bits
//! required to achieve a given FPP and NDV:
//!
//! ```text
//! m = -k * n / ln(1 - f^(1/k))
//! ```
//!
//! SBBFs use eight hash functions to cleanly fit in SIMD lanes<sup>[2][sbbf-paper]</sup>, therefore
//! `k` is set to 8. The SBBF will spread those `m` bits across a set of `b` blocks that
//! are each 256 bits, i.e., 32 bytes, in size. The number of blocks is chosen as:
//!
//! ```text
//! b = NP2(m/8) / 32
//! ```
//!
//! Where, `NP2` denotes *the next power of two*, and `m` is divided by 8 to be represented as bytes.
//!
//! Here is a table of calculated sizes for various FPP and NDV:
//!
//! | NDV       | FPP       | b       | Size (KB) |
//! |-----------|-----------|---------|-----------|
//! | 10,000    | 0.1       | 256     | 8         |
//! | 10,000    | 0.01      | 512     | 16        |
//! | 10,000    | 0.001     | 1,024   | 32        |
//! | 10,000    | 0.0001    | 1,024   | 32        |
//! | 100,000   | 0.1       | 4,096   | 128       |
//! | 100,000   | 0.01      | 4,096   | 128       |
//! | 100,000   | 0.001     | 8,192   | 256       |
//! | 100,000   | 0.0001    | 16,384  | 512       |
//! | 100,000   | 0.00001   | 16,384  | 512       |
//! | 1,000,000 | 0.1       | 32,768  | 1,024     |
//! | 1,000,000 | 0.01      | 65,536  | 2,048     |
//! | 1,000,000 | 0.001     | 65,536  | 2,048     |
//! | 1,000,000 | 0.0001    | 131,072 | 4,096     |
//! | 1,000,000 | 0.00001   | 131,072 | 4,096     |
//! | 1,000,000 | 0.000001  | 262,144 | 8,192     |
//!
//! [parquet-bf-spec]: https://github.com/apache/parquet-format/blob/master/BloomFilter.md
//! [sbbf-paper]: https://arxiv.org/pdf/2101.01719
//! [bf-formulae]: http://tfk.mit.edu/pdf/bloom.pdf

use core::simd::Simd;
#[cfg(not(target_arch = "x86_64"))]
use core::simd::cmp::SimdPartialEq;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::__m256i;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::_mm256_mullo_epi32;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::_mm256_set1_epi32;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::_mm256_sllv_epi32;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::_mm256_srli_epi32;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::_mm256_testc_si256;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::Runtime;
use databend_common_expression::types::MutableBitmap;

/// Salt values as defined in the [spec](https://github.com/apache/parquet-format/blob/master/BloomFilter.md#technical-approach).
const SALT: [u32; 8] = [
    0x47b6137b_u32,
    0x44974d91_u32,
    0x8824ad5b_u32,
    0xa2b7289d_u32,
    0x705495c7_u32,
    0x2df1424b_u32,
    0x9efc4947_u32,
    0x5c6bfb31_u32,
];

/// Each block is 256 bits, broken up into eight contiguous "words", each consisting of 32 bits.
/// Each word is thought of as an array of bits; each bit is either "set" or "not set".
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
#[repr(transparent)]
struct Block([u32; 8]);

type U32x8 = Simd<u32, 8>;

impl Block {
    const ZERO: Block = Block([0; 8]);

    /// takes as its argument a single unsigned 32-bit integer and returns a block in which each
    /// word has exactly one bit set.
    fn mask(x: u32) -> Self {
        Self(Self::mask_simd(x).to_array())
    }

    #[inline]
    #[cfg(not(target_endian = "little"))]
    fn to_ne_bytes(self) -> [u8; 32] {
        // SAFETY: [u32; 8] and [u8; 32] have the same size and neither has invalid bit patterns.
        unsafe { std::mem::transmute(self.0) }
    }

    #[inline]
    #[cfg(not(target_endian = "little"))]
    fn to_le_bytes(self) -> [u8; 32] {
        self.swap_bytes().to_ne_bytes()
    }

    #[inline]
    #[cfg(not(target_endian = "little"))]
    fn swap_bytes(mut self) -> Self {
        self.0.iter_mut().for_each(|x| *x = x.swap_bytes());
        self
    }

    /// Setting every bit in the block that was also set in the result from mask
    fn insert(&mut self, hash: u32) {
        let mask = Self::mask(hash);
        for i in 0..8 {
            self[i] |= mask[i];
        }
    }

    /// Returns true when every bit that is set in the result of mask is also set in the block.
    ///
    /// Tests all eight words at once, with no data-dependent branch. On aarch64 this is several
    /// times faster than testing the words one by one, whose early exit mispredicts at the word
    /// fill of runtime filters (about half the bits set).
    #[cfg(not(target_arch = "x86_64"))]
    #[inline]
    fn check(&self, hash: u32) -> bool {
        let mask = Self::mask_simd(hash);
        (U32x8::from_array(self.0) & mask)
            .simd_ne(U32x8::splat(0))
            .all()
    }

    /// Returns true when every bit that is set in the result of mask is also set in the block.
    ///
    /// x86_64 builds target SSE4.2, which has no per-lane variable shift, so the SIMD form
    /// compiles to scalar lane code there. Batches use `check_hash_batch_avx2` when available.
    #[cfg(target_arch = "x86_64")]
    fn check(&self, hash: u32) -> bool {
        for (slot, salt) in self.0.iter().zip(SALT) {
            let bit_index = hash.wrapping_mul(salt) >> 27;
            if slot & (1 << bit_index) == 0 {
                return false;
            }
        }
        true
    }

    /// Returns the bitwise OR of two blocks.
    #[inline]
    fn union(&self, other: &Block) -> Block {
        Block(std::array::from_fn(|i| self.0[i] | other.0[i]))
    }

    /// Probability that a uniformly random hash which maps to this block is reported as present.
    ///
    /// A check tests one bit per word, and the bit position in each word is uniform over 32 bits.
    #[inline]
    fn fpp(&self) -> f64 {
        self.0
            .iter()
            .map(|word| word.count_ones() as f64 / u32::BITS as f64)
            .product()
    }

    #[inline(always)]
    fn mask_simd(x: u32) -> U32x8 {
        let hash_vec = U32x8::splat(x);
        let salt_vec = U32x8::from_array(SALT);
        let bit_index = (hash_vec * salt_vec) >> U32x8::splat(27);
        U32x8::splat(1) << bit_index
    }
}

impl std::ops::Index<usize> for Block {
    type Output = u32;

    #[inline]
    fn index(&self, index: usize) -> &Self::Output {
        self.0.index(index)
    }
}

impl std::ops::IndexMut<usize> for Block {
    #[inline]
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        self.0.index_mut(index)
    }
}

#[derive(Debug)]
#[repr(transparent)]
struct BlockAtomic([AtomicU32; 8]);

impl BlockAtomic {
    fn new() -> Self {
        Self(std::array::from_fn(|_| AtomicU32::new(0)))
    }

    fn insert(&self, hash: u32) {
        let mask = Block::mask(hash);
        for (slot, value) in self.0.iter().zip(mask.0.iter()) {
            slot.fetch_or(*value, Ordering::Relaxed);
        }
    }
}

/// A split block Bloom filter.
///
/// The creation of this structure is based on the [`crate::file::properties::BloomFilterProperties`]
/// struct set via [`crate::file::properties::WriterProperties`] and is thus hidden by default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sbbf(Vec<Block>);

#[derive(Debug)]
pub struct SbbfAtomic(Vec<BlockAtomic>);

pub(crate) const BITSET_MIN_LENGTH: usize = 32;
pub(crate) const BITSET_MAX_LENGTH: usize = 128 * 1024 * 1024;

#[inline]
fn hash_to_block_index_for_blocks(hash: u64, num_blocks: usize) -> usize {
    unsafe { (((hash >> 32).unchecked_mul(num_blocks as u64)) >> 32) as usize }
}

#[inline]
fn optimal_num_of_bytes(num_bytes: usize) -> usize {
    let num_bytes = num_bytes.min(BITSET_MAX_LENGTH);
    let num_bytes = num_bytes.max(BITSET_MIN_LENGTH);
    num_bytes.next_power_of_two()
}

#[inline]
fn floor_power_of_two(value: usize) -> usize {
    debug_assert!(value > 0);
    1usize << (usize::BITS - 1 - value.leading_zeros())
}

#[inline]
fn optimal_num_of_bytes_capped(num_bytes: usize, max_bytes: usize) -> usize {
    let cap = floor_power_of_two(max_bytes.clamp(BITSET_MIN_LENGTH, BITSET_MAX_LENGTH));
    optimal_num_of_bytes(num_bytes.min(cap))
}

// see http://algo2.iti.kit.edu/documents/cacheefficientbloomfilters-jea.pdf
// given fpp = (1 - e^(-k * n / m)) ^ k
// we have m = - k * n / ln(1 - fpp ^ (1 / k))
// where k = number of hash functions, m = number of bits, n = number of distinct values
#[inline]
fn num_of_bits_from_ndv_fpp(ndv: u64, fpp: f64) -> usize {
    let num_bits = -8.0 * ndv as f64 / (1.0 - fpp.powf(1.0 / 8.0)).ln();
    num_bits as usize
}

impl Sbbf {
    /// Compute the power-of-two byte size for an [Sbbf] sized for `(ndv, fpp)`,
    /// bounded above by `max_bytes` (rounded down to a power of two within `[BITSET_MIN_LENGTH, BITSET_MAX_LENGTH]`).
    pub fn optimal_bytes_for_ndv_fpp_max_bytes(
        ndv: u64,
        fpp: f64,
        max_bytes: usize,
    ) -> Result<usize, String> {
        if !(0.0..1.0).contains(&fpp) {
            return Err(format!(
                "False positive probability must be between 0.0 and 1.0, got {fpp}"
            ));
        }
        let num_bits = num_of_bits_from_ndv_fpp(ndv, fpp);
        Ok(optimal_num_of_bytes_capped(num_bits / 8, max_bytes))
    }

    /// Create a new [Sbbf] with given number of distinct values and false positive probability.
    /// Will return an error if `fpp` is greater than or equal to 1.0 or less than 0.0.
    pub fn new_with_ndv_fpp(ndv: u64, fpp: f64) -> Result<Self, String> {
        Self::new_with_ndv_fpp_max_bytes(ndv, fpp, BITSET_MAX_LENGTH)
    }

    /// Create a new [Sbbf] sized for `(ndv, fpp)` with memory strictly bounded by `max_bytes`.
    pub fn new_with_ndv_fpp_max_bytes(
        ndv: u64,
        fpp: f64,
        max_bytes: usize,
    ) -> Result<Self, String> {
        let num_bytes = Self::optimal_bytes_for_ndv_fpp_max_bytes(ndv, fpp, max_bytes)?;
        Ok(Self::new_with_num_of_bytes(num_bytes))
    }

    /// Create a new [Sbbf] with the requested byte capacity (clamped and rounded to a power of two).
    pub fn with_num_of_bytes(num_bytes: usize) -> Self {
        Self::new_with_num_of_bytes(num_bytes)
    }

    /// Create a new [Sbbf] with given number of bytes, the exact number of bytes will be adjusted
    /// to the next power of two bounded by [BITSET_MIN_LENGTH] and [BITSET_MAX_LENGTH].
    pub(crate) fn new_with_num_of_bytes(num_bytes: usize) -> Self {
        let num_bytes = optimal_num_of_bytes(num_bytes);
        assert_eq!(num_bytes % size_of::<Block>(), 0);
        let num_blocks = num_bytes / size_of::<Block>();
        let bitset = vec![Block::ZERO; num_blocks];
        Self(bitset)
    }

    #[inline]
    fn hash_to_block_index(&self, hash: u64) -> usize {
        // unchecked_mul is unstable, but in reality this is safe, we'd just use saturating mul
        // but it will not saturate
        hash_to_block_index_for_blocks(hash, self.0.len())
    }

    /// Insert a hash into the filter. The caller must provide a well-distributed 64-bit hash.
    pub fn insert_hash(&mut self, hash: u64) {
        let block_index = self.hash_to_block_index(hash);
        self.0[block_index].insert(hash as u32)
    }

    /// Insert a batch of hashes into the filter.
    pub fn insert_hash_batch(&mut self, hashes: &[u64]) {
        for &hash in hashes {
            let block_index = self.hash_to_block_index(hash);
            self.0[block_index].insert(hash as u32);
        }
    }

    /// Check if a hash is in the filter. May return
    /// true for values that was never inserted ("false positive")
    /// but will always return false if a hash has not been inserted.
    pub fn check_hash(&self, hash: u64) -> bool {
        let block_index = self.hash_to_block_index(hash);
        self.0[block_index].check(hash as u32)
    }

    /// Check a batch of hashes. Bit `i` of the result is set when `hashes[i]` may be in the filter.
    pub fn check_hash_batch(&self, hashes: &[u64]) -> MutableBitmap {
        #[cfg(target_arch = "x86_64")]
        if std::arch::is_x86_feature_detected!("avx2") {
            let mut bitmap = MutableBitmap::from_len_zeroed(hashes.len());
            // SAFETY: AVX2 support was checked before entering the target-feature function.
            unsafe { self.check_hash_batch_avx2(hashes, &mut |index| bitmap.set(index, true)) };
            return bitmap;
        }

        // Packs 64 results per word without a branch on the result.
        MutableBitmap::from_trusted_len_iter(hashes.iter().map(|&hash| self.check_hash(hash)))
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2")]
    unsafe fn check_hash_batch_avx2<F>(&self, hashes: &[u64], on_match: &mut F)
    where F: FnMut(usize) {
        // SAFETY: the pointer covers all eight salt values and read_unaligned handles alignment.
        let salts = unsafe { SALT.as_ptr().cast::<__m256i>().read_unaligned() };
        let ones = _mm256_set1_epi32(1);

        for (idx, &hash) in hashes.iter().enumerate() {
            let block_index = self.hash_to_block_index(hash);
            let hash = _mm256_set1_epi32(hash as u32 as i32);
            let bit_indices = _mm256_srli_epi32::<27>(_mm256_mullo_epi32(hash, salts));
            let mask = _mm256_sllv_epi32(ones, bit_indices);
            // SAFETY: the pointer covers the complete block and read_unaligned handles alignment.
            let block = unsafe {
                self.0[block_index]
                    .0
                    .as_ptr()
                    .cast::<__m256i>()
                    .read_unaligned()
            };

            if _mm256_testc_si256(block, mask) != 0 {
                on_match(idx);
            }
        }
    }

    /// Merge another bloom filter into this one (bitwise OR operation)
    /// Panics if the filters have different sizes
    pub fn union(&mut self, other: &Self) {
        assert_eq!(
            self.0.len(),
            other.0.len(),
            "Cannot union bloom filters of different sizes"
        );

        for (self_block, other_block) in self.0.iter_mut().zip(other.0.iter()) {
            for i in 0..8 {
                self_block[i] |= other_block[i];
            }
        }
    }

    /// Shrink the filter in place while its estimated FPP stays within `target_fpp`.
    ///
    /// The filter is sized from an upper bound of inserted items. When many inserted hashes are
    /// duplicates, most blocks stay sparse and the filter is larger than it needs to be. Folding
    /// halves the number of blocks one level at a time, until the next level would exceed
    /// `target_fpp` or only one block remains. Freed memory is returned to the allocator.
    ///
    /// ## Why adjacent blocks
    ///
    /// The block index is `((hash >> 32) * num_blocks) >> 32`. When `num_blocks` is halved, the
    /// new index is `floor(old_index / 2)`, so blocks `2i` and `2i + 1` merge into block `i`.
    /// The result is bit-for-bit equal to a filter of half the size with the same hashes inserted.
    ///
    /// ## Correctness
    ///
    /// Folding only ORs blocks together, so every bit set before folding is still set after it.
    /// Folding never introduces false negatives.
    ///
    /// ## FPP estimate
    ///
    /// Before each level is applied, the FPP of the candidate result is computed as the mean of
    /// `prod_w(popcount(w) / 32)` over all candidate blocks. This is the expected FPP for
    /// uniformly random probe hashes. An estimate from the average fill rate alone is lower
    /// than this value when blocks are unevenly loaded, and can fold past the target.
    pub fn fold_to_target_fpp(&mut self, target_fpp: f64) {
        let mut len = self.0.len();
        // Halving preserves block indices only when every level divides evenly.
        if !len.is_power_of_two() {
            return;
        }

        while len >= 2 {
            let half = len / 2;
            let estimated_fpp = (0..half)
                .map(|i| self.0[2 * i].union(&self.0[2 * i + 1]).fpp())
                .sum::<f64>()
                / half as f64;
            if estimated_fpp > target_fpp {
                break;
            }

            // Writing index `i` only reads indices `2i` and `2i + 1`, which are not yet overwritten.
            for i in 0..half {
                self.0[i] = self.0[2 * i].union(&self.0[2 * i + 1]);
            }
            len = half;
        }

        if len < self.0.len() {
            self.0.truncate(len);
            self.0.shrink_to_fit();
        }
    }

    /// Fold this filter down to `target_blocks` (a power of two <= `self.num_blocks()`).
    pub fn fold_to_blocks(&mut self, target_blocks: usize) {
        let mut len = self.0.len();
        if target_blocks == 0
            || target_blocks >= len
            || !len.is_power_of_two()
            || !target_blocks.is_power_of_two()
        {
            return;
        }
        while len > target_blocks {
            let half = len / 2;
            for i in 0..half {
                self.0[i] = self.0[2 * i].union(&self.0[2 * i + 1]);
            }
            len = half;
        }
        self.0.truncate(len);
        self.0.shrink_to_fit();
    }

    /// Merge another bloom filter into this one, folding the larger power-of-two filter down to
    /// match if their block counts differ.
    pub fn union_folding(&mut self, mut other: Self) {
        if self.0.len() > other.0.len() {
            self.fold_to_blocks(other.0.len());
        } else if other.0.len() > self.0.len() {
            other.fold_to_blocks(self.0.len());
        }
        self.union(&other);
    }

    pub fn num_blocks(&self) -> usize {
        self.0.len()
    }

    pub fn byte_len(&self) -> usize {
        self.0.len() * size_of::<Block>()
    }

    /// Export all blocks as a flat vector of `u32` words (8 words per block).
    pub fn to_u32_words(&self) -> Vec<u32> {
        let mut words = Vec::with_capacity(self.0.len() * 8);
        for block in &self.0 {
            words.extend_from_slice(&block.0);
        }
        words
    }

    /// Reconstruct an [Sbbf] from a flat slice of `u32` words (8 words per block).
    pub fn from_u32_words(words: &[u32]) -> Result<Self, String> {
        if words.len() < 8 || !words.len().is_multiple_of(8) {
            return Err(format!(
                "Invalid Sbbf word length {}: must be a non-zero multiple of 8",
                words.len()
            ));
        }
        let num_blocks = words.len() / 8;
        if !num_blocks.is_power_of_two() {
            return Err(format!(
                "Invalid Sbbf block count {}: must be a power of two",
                num_blocks
            ));
        }
        let (chunks, _) = words.as_chunks::<8>();
        let blocks = chunks.iter().map(|&chunk| Block(chunk)).collect();
        Ok(Self(blocks))
    }

    /// Return the total in memory size of this bloom filter in bytes
    pub fn estimated_memory_size(&self) -> usize {
        self.0.capacity() * std::mem::size_of::<Block>()
    }
}

impl SbbfAtomic {
    pub fn new_with_ndv_fpp(ndv: u64, fpp: f64) -> Result<Self, String> {
        Self::new_with_ndv_fpp_max_bytes(ndv, fpp, BITSET_MAX_LENGTH)
    }

    pub fn new_with_ndv_fpp_max_bytes(
        ndv: u64,
        fpp: f64,
        max_bytes: usize,
    ) -> Result<Self, String> {
        let num_bytes = Sbbf::optimal_bytes_for_ndv_fpp_max_bytes(ndv, fpp, max_bytes)?;
        Ok(Self::new_with_num_of_bytes(num_bytes))
    }

    pub fn with_num_of_bytes(num_bytes: usize) -> Self {
        Self::new_with_num_of_bytes(num_bytes)
    }

    pub(crate) fn new_with_num_of_bytes(num_bytes: usize) -> Self {
        let num_bytes = optimal_num_of_bytes(num_bytes);
        assert_eq!(size_of::<BlockAtomic>(), size_of::<Block>());
        assert_eq!(num_bytes % size_of::<BlockAtomic>(), 0);
        let num_blocks = num_bytes / size_of::<BlockAtomic>();
        let bitset = (0..num_blocks).map(|_| BlockAtomic::new()).collect();
        Self(bitset)
    }

    #[inline]
    fn hash_to_block_index(&self, hash: u64) -> usize {
        hash_to_block_index_for_blocks(hash, self.0.len())
    }

    pub fn insert_hash(&self, hash: u64) {
        let block_index = self.hash_to_block_index(hash);
        self.0[block_index].insert(hash as u32)
    }

    pub fn insert_hash_batch(&self, hashes: &[u64]) {
        for &hash in hashes {
            self.insert_hash(hash);
        }
    }

    pub fn insert_hash_batch_parallel(self, hashes: Vec<u64>, max_threads: usize) -> Self {
        if hashes.is_empty() || max_threads <= 1 || self.0.len() < 2 {
            self.insert_hash_batch(&hashes);
            return self;
        }

        let worker_nums = max_threads.min(hashes.len()).max(1);
        let chunk_size = hashes.len().div_ceil(worker_nums).max(1);
        let runtime = Runtime::with_worker_threads(worker_nums, Some("sbbf-insert".to_string()))
            .expect("failed to create runtime for inserting bloom filter hashes");

        let hashes = Arc::new(hashes);
        let builder = Arc::new(self);
        let total = hashes.len();
        let mut join_handlers = Vec::with_capacity(total.div_ceil(chunk_size));

        for start in (0..total).step_by(chunk_size) {
            let end = (start + chunk_size).min(total);
            let hashes = hashes.clone();
            let builder = builder.clone();

            let handler = runtime.spawn(async move {
                for hash in &hashes[start..end] {
                    builder.insert_hash(*hash);
                }
            });
            join_handlers.push(handler);
        }

        runtime
            .block_on(async move {
                for handler in join_handlers {
                    handler.await?;
                }
                Ok(())
            })
            .expect("runtime bloom filter insert tasks failed");

        Arc::try_unwrap(builder)
            .expect("unexpected extra references when finishing bloom filter insert")
    }

    pub fn finish(self) -> Sbbf {
        // `BlockAtomic` and `Block` share layout (size 32, align 4), so consuming by value
        // allows `Vec::collect` to reuse the existing heap allocation in place.
        let blocks: Vec<Block> = self
            .0
            .into_iter()
            .map(|block| Block(block.0.map(AtomicU32::into_inner)))
            .collect();
        Sbbf(blocks)
    }

    pub fn estimated_memory_size(&self) -> usize {
        self.0.capacity() * size_of::<BlockAtomic>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mix_hash(mut value: u64) -> u64 {
        value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        value ^ (value >> 31)
    }

    #[test]
    fn test_mask_set_quick_check() {
        for i in 0..1_000_000 {
            let result = Block::mask(i);
            assert!(result.0.iter().all(|&x| x.is_power_of_two()));
        }
    }

    #[test]
    fn test_block_insert_and_check() {
        for i in 0..1_000_000 {
            let mut block = Block::ZERO;
            block.insert(i);
            assert!(block.check(i));
        }
    }

    #[test]
    fn test_sbbf_insert_and_check() {
        let mut sbbf = Sbbf(vec![Block::ZERO; 1_000]);
        for i in 0..1_000_000 {
            sbbf.insert_hash(i);
            assert!(sbbf.check_hash(i));
        }
    }

    #[test]
    fn test_sbbf_batch_insert_and_check() {
        let mut sbbf = Sbbf(vec![Block::ZERO; 1_000]);
        let hashes: Vec<u64> = (0..10_000).collect();
        sbbf.insert_hash_batch(&hashes);
        let bitmap = sbbf.check_hash_batch(&hashes);
        assert_eq!(bitmap.len(), hashes.len());
        assert_eq!(bitmap.null_count(), 0);
    }

    #[test]
    fn test_block_check_tests_every_word() {
        let mut populated = Block::ZERO;
        for hash in (0..64).map(mix_hash) {
            populated.insert(hash as u32);
        }
        // One word left empty: every hash must be rejected.
        let mut one_empty_word = Block([u32::MAX; 8]);
        one_empty_word[5] = 0;

        for block in [Block::ZERO, Block([u32::MAX; 8]), populated, one_empty_word] {
            for hash in (0..100_000).map(|i| mix_hash(i) as u32) {
                let mask = Block::mask(hash);
                let expected = (0..8).all(|i| block[i] & mask[i] != 0);
                assert_eq!(block.check(hash), expected);
            }
        }
    }

    #[test]
    fn test_sbbf_batch_check_matches_scalar() {
        let inserted = (0..10_000).map(mix_hash).collect::<Vec<_>>();
        let mut sbbf = Sbbf::new_with_ndv_fpp(inserted.len() as u64, 0.01).unwrap();
        sbbf.insert_hash_batch(&inserted);

        let probes = (0..100_000)
            .map(|index| {
                if index % 4 == 0 {
                    inserted[index % inserted.len()]
                } else {
                    mix_hash((index + 100_000) as u64)
                }
            })
            .collect::<Vec<_>>();
        // Lengths around the 64-row packing word.
        for len in [0, 1, 7, 8, 63, 64, 65, 129, probes.len()] {
            let probes = &probes[..len];
            let expected = probes
                .iter()
                .map(|&hash| sbbf.check_hash(hash))
                .collect::<Vec<_>>();
            let bitmap = sbbf.check_hash_batch(probes);
            assert_eq!(bitmap.len(), len);
            assert_eq!(bitmap.iter().collect::<Vec<_>>(), expected);
            assert_eq!(
                bitmap.null_count(),
                expected.iter().filter(|hit| !**hit).count()
            );
        }
        assert!(probes.iter().step_by(4).all(|&hash| sbbf.check_hash(hash)));
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_sbbf_avx2_check_matches_scalar() {
        if !std::arch::is_x86_feature_detected!("avx2") {
            return;
        }

        let mut populated = Block::ZERO;
        for hash in (0..64).map(mix_hash) {
            populated.insert(hash as u32);
        }

        for block in [Block::ZERO, Block([u32::MAX; 8]), populated] {
            let sbbf = Sbbf(vec![block]);
            let hashes = (0..100_000).map(mix_hash).collect::<Vec<_>>();
            let expected = hashes
                .iter()
                .enumerate()
                .filter_map(|(index, &hash)| sbbf.check_hash(hash).then_some(index))
                .collect::<Vec<_>>();
            let mut actual = Vec::new();
            // SAFETY: AVX2 support was checked before calling the target-feature function.
            unsafe { sbbf.check_hash_batch_avx2(&hashes, &mut |index| actual.push(index)) };

            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn test_sbbf_union() {
        let mut filter1 = Sbbf::new_with_ndv_fpp(100, 0.01).unwrap();
        for i in 0..50 {
            filter1.insert_hash(i);
        }

        let mut filter2 = Sbbf::new_with_ndv_fpp(100, 0.01).unwrap();
        for i in 50..100 {
            filter2.insert_hash(i);
        }

        filter1.union(&filter2);

        for i in 0..100 {
            assert!(filter1.check_hash(i));
        }
    }

    #[test]
    fn test_sbbf_atomic_parallel_matches_serial() {
        let hashes: Vec<u64> = (0..100_000)
            .map(|i| {
                let val = i as u64;
                val.wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407)
            })
            .collect();

        let mut serial = Sbbf::new_with_ndv_fpp(hashes.len() as u64, 0.01).unwrap();
        serial.insert_hash_batch(&hashes);

        let builder = SbbfAtomic::new_with_ndv_fpp(hashes.len() as u64, 0.01).unwrap();
        let builder = builder.insert_hash_batch_parallel(hashes.clone(), 8);
        let atomic = builder.finish();

        for hash in &hashes {
            assert_eq!(serial.check_hash(*hash), atomic.check_hash(*hash));
        }
    }

    fn blocks(sbbf: &Sbbf) -> Vec<[u32; 8]> {
        sbbf.0.iter().map(|block| block.0).collect()
    }

    fn measured_fpp(sbbf: &Sbbf, num_probes: u64) -> f64 {
        // Probe values are disjoint from inserted values, and mix_hash is a bijection.
        let false_positives = (0..num_probes)
            .filter(|i| sbbf.check_hash(mix_hash((1 << 40) + i)))
            .count();
        false_positives as f64 / num_probes as f64
    }

    #[test]
    fn test_sbbf_fold_has_no_false_negative() {
        let hashes = (0..10_000).map(mix_hash).collect::<Vec<_>>();
        let mut sbbf = Sbbf::new_with_ndv_fpp(3_000_000, 0.01).unwrap();
        sbbf.insert_hash_batch(&hashes);
        sbbf.fold_to_target_fpp(0.01);

        assert!(sbbf.0.len() < 131_072);
        assert!(hashes.iter().all(|hash| sbbf.check_hash(*hash)));
    }

    #[test]
    fn test_sbbf_fold_equals_rebuild_at_folded_size() {
        let hashes = (0..500).map(mix_hash).collect::<Vec<_>>();
        let mut folded = Sbbf::new_with_num_of_bytes(1024 * size_of::<Block>());
        folded.insert_hash_batch(&hashes);
        folded.fold_to_target_fpp(0.01);
        assert!(folded.0.len() < 1024);

        let mut rebuilt = Sbbf::new_with_num_of_bytes(folded.0.len() * size_of::<Block>());
        rebuilt.insert_hash_batch(&hashes);

        assert_eq!(blocks(&folded), blocks(&rebuilt));
    }

    #[test]
    fn test_sbbf_fold_keeps_measured_fpp_within_target() {
        for ndv in [1_000, 10_000, 100_000, 1_000_000] {
            let mut sbbf = Sbbf::new_with_ndv_fpp(3_000_000, 0.01).unwrap();
            let original_blocks = sbbf.0.len();
            for i in 0..ndv {
                sbbf.insert_hash(mix_hash(i));
            }
            sbbf.fold_to_target_fpp(0.01);

            assert!(sbbf.0.len() < original_blocks, "ndv {ndv} did not fold");
            let fpp = measured_fpp(&sbbf, 200_000);
            assert!(fpp < 0.012, "ndv {ndv} measured fpp {fpp}");
        }
    }

    #[test]
    fn test_sbbf_fold_keeps_fully_loaded_filter() {
        // 216_647 items fill 8192 blocks to the sizing formula's limit with no rounding slack.
        let mut sbbf = Sbbf::new_with_num_of_bytes(8192 * size_of::<Block>());
        for i in 0..216_647 {
            sbbf.insert_hash(mix_hash(i));
        }
        let before = blocks(&sbbf);
        sbbf.fold_to_target_fpp(0.01);

        assert_eq!(blocks(&sbbf), before);
    }

    #[test]
    fn test_sbbf_fold_empty_filter_to_one_block() {
        let mut sbbf = Sbbf::new_with_ndv_fpp(3_000_000, 0.01).unwrap();
        sbbf.fold_to_target_fpp(0.01);

        assert_eq!(sbbf.0.len(), 1);
        assert!(!sbbf.check_hash(mix_hash(1)));
    }

    #[test]
    fn test_sbbf_fold_releases_memory() {
        let mut sbbf = Sbbf::new_with_ndv_fpp(3_000_000, 0.01).unwrap();
        for i in 0..1_000 {
            sbbf.insert_hash(mix_hash(i));
        }
        sbbf.fold_to_target_fpp(0.01);

        assert_eq!(
            sbbf.estimated_memory_size(),
            sbbf.0.len() * size_of::<Block>()
        );
    }

    #[test]
    fn test_sbbf_atomic_fold_matches_serial_fold() {
        let hashes = (0..5_000).map(mix_hash).collect::<Vec<_>>();

        let mut serial = Sbbf::new_with_ndv_fpp(100_000, 0.01).unwrap();
        serial.insert_hash_batch(&hashes);
        serial.fold_to_target_fpp(0.01);

        let mut atomic = SbbfAtomic::new_with_ndv_fpp(100_000, 0.01)
            .unwrap()
            .insert_hash_batch_parallel(hashes, 8)
            .finish();
        atomic.fold_to_target_fpp(0.01);

        assert_eq!(blocks(&atomic), blocks(&serial));
    }

    #[test]
    fn test_optimal_num_of_bytes() {
        for (input, expected) in &[
            (0, 32),
            (9, 32),
            (31, 32),
            (32, 32),
            (33, 64),
            (99, 128),
            (1024, 1024),
            (999_000_000, 128 * 1024 * 1024),
        ] {
            assert_eq!(*expected, optimal_num_of_bytes(*input));
        }
    }

    #[test]
    fn test_num_of_bits_from_ndv_fpp() {
        for (fpp, ndv, num_bits) in &[
            (0.1, 10, 57),
            (0.01, 10, 96),
            (0.001, 10, 146),
            (0.1, 100, 577),
            (0.01, 100, 968),
            (0.001, 100, 1460),
            (0.1, 1000, 5772),
            (0.01, 1000, 9681),
            (0.001, 1000, 14607),
            (0.1, 10000, 57725),
            (0.01, 10000, 96815),
            (0.001, 10000, 146076),
            (0.1, 100000, 577254),
            (0.01, 100000, 968152),
            (0.001, 100000, 1460769),
            (0.1, 1000000, 5772541),
            (0.01, 1000000, 9681526),
            (0.001, 1000000, 14607697),
            (1e-50, 1_000_000_000_000, 14226231280773240832),
        ] {
            assert_eq!(*num_bits, num_of_bits_from_ndv_fpp(*ndv, *fpp) as u64);
        }
    }

    #[test]
    fn test_sbbf_new_with_ndv_fpp_max_bytes_caps_size() {
        const CAP_64_MIB: usize = 64 * 1024 * 1024;
        // 20M keys at 1% FPP -> 32 MiB (< 64 MiB cap)
        assert_eq!(
            Sbbf::optimal_bytes_for_ndv_fpp_max_bytes(20_000_000, 0.01, CAP_64_MIB).unwrap(),
            32 * 1024 * 1024
        );
        // 32M keys at 1% FPP -> 64 MiB (hits 64 MiB cap)
        assert_eq!(
            Sbbf::optimal_bytes_for_ndv_fpp_max_bytes(32_000_000, 0.01, CAP_64_MIB).unwrap(),
            CAP_64_MIB
        );
        // 100M keys at 1% FPP -> strictly capped at 64 MiB (never 128 MiB)
        assert_eq!(
            Sbbf::optimal_bytes_for_ndv_fpp_max_bytes(100_000_000, 0.01, CAP_64_MIB).unwrap(),
            CAP_64_MIB
        );
        // Non-power-of-two cap floors safely to a power of two <= cap.
        let small = Sbbf::new_with_ndv_fpp_max_bytes(1_000_000, 0.01, 500_000).unwrap();
        assert_eq!(small.byte_len(), 256 * 1024);
        assert!(small.estimated_memory_size() <= 500_000);
    }

    #[test]
    fn test_sbbf_u32_words_roundtrip_and_union_folding() {
        let hashes_a: Vec<u64> = (0..2_000).map(mix_hash).collect();
        let hashes_b: Vec<u64> = (2_000..4_000).map(|i| mix_hash(i + 10_000)).collect();

        let mut a = Sbbf::with_num_of_bytes(16 * 1024);
        a.insert_hash_batch(&hashes_a);
        let roundtrip = Sbbf::from_u32_words(&a.to_u32_words()).unwrap();
        assert_eq!(a, roundtrip);

        let mut b = Sbbf::with_num_of_bytes(4 * 1024);
        b.insert_hash_batch(&hashes_b);

        // Union of different power-of-two sizes folds the larger one down cleanly with zero FNs.
        a.union_folding(b);
        assert_eq!(a.byte_len(), 4 * 1024);
        assert!(hashes_a.iter().all(|&h| a.check_hash(h)));
        assert!(hashes_b.iter().all(|&h| a.check_hash(h)));
    }
}
