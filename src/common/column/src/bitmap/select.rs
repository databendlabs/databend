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

//! Moving bits between a bitmap and the rows another bitmap sets, 64 rows at a time.

use super::Bitmap;
use super::utils::BitChunks;

/// Sets the rows of `outer` to the bits of `inner`, which has a bit per row `outer` sets:
/// the `k`-th set row of `outer` takes bit `k` of `inner`. Rows `outer` does not set are unset.
pub fn expand(outer: &Bitmap, inner: &Bitmap) -> Bitmap {
    assert_eq!(outer.true_count(), inner.len());
    if inner.null_count() == 0 {
        return outer.clone();
    }
    if outer.null_count() == 0 {
        return inner.clone();
    }
    if inner.null_count() == inner.len() {
        return Bitmap::new_zeroed(outer.len());
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("bmi2") {
        // SAFETY: the CPU supports BMI2.
        return unsafe { expand_bmi2(outer, inner) };
    }
    expand_with(outer, inner, deposit)
}

/// The bits of `bitmap` at the rows `outer` sets, in order: the inverse of [`expand`].
pub fn compress(outer: &Bitmap, bitmap: &Bitmap) -> Bitmap {
    assert_eq!(outer.len(), bitmap.len());
    if outer.null_count() == 0 {
        return bitmap.clone();
    }
    if outer.null_count() == outer.len() {
        return Bitmap::new();
    }
    if bitmap.null_count() == 0 {
        return Bitmap::new_trued(outer.true_count());
    }
    if bitmap.null_count() == bitmap.len() {
        return Bitmap::new_zeroed(outer.true_count());
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("bmi2") {
        // SAFETY: the CPU supports BMI2.
        return unsafe { compress_bmi2(outer, bitmap) };
    }
    compress_with(outer, bitmap, extract)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "bmi2")]
fn expand_bmi2(outer: &Bitmap, inner: &Bitmap) -> Bitmap {
    expand_with(outer, inner, |bits, mask| {
        std::arch::x86_64::_pdep_u64(bits, mask)
    })
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "bmi2")]
fn compress_bmi2(outer: &Bitmap, bitmap: &Bitmap) -> Bitmap {
    compress_with(outer, bitmap, |bits, mask| {
        std::arch::x86_64::_pext_u64(bits, mask)
    })
}

#[inline(always)]
fn expand_with(outer: &Bitmap, inner: &Bitmap, deposit: impl Fn(u64, u64) -> u64) -> Bitmap {
    let mut reader = BitReader::new(inner);
    let chunks = outer.chunks::<u64>();
    let remainder = chunks.remainder() & low_bits(chunks.remainder_len() as u32);
    let mut bytes = Vec::with_capacity((chunks.size_hint().0 + 1) * 8);
    for mask in chunks.chain(std::iter::once(remainder)) {
        let word = deposit(reader.take(mask.count_ones()), mask);
        bytes.extend_from_slice(&word.to_ne_bytes());
    }
    Bitmap::from_u8_vec(bytes, outer.len())
}

#[inline(always)]
fn compress_with(outer: &Bitmap, bitmap: &Bitmap, extract: impl Fn(u64, u64) -> u64) -> Bitmap {
    let outer_chunks = outer.chunks::<u64>();
    let bitmap_chunks = bitmap.chunks::<u64>();
    let remainder = (
        outer_chunks.remainder() & low_bits(outer_chunks.remainder_len() as u32),
        bitmap_chunks.remainder(),
    );
    let mut writer = BitWriter::with_capacity(outer.true_count());
    for (mask, bits) in outer_chunks
        .zip(bitmap_chunks)
        .chain(std::iter::once(remainder))
    {
        writer.push(extract(bits, mask), mask.count_ones());
    }
    writer.finish()
}

/// Software `pdep`: bit `k` of `bits` goes to the `k`-th set bit of `mask`.
fn deposit(mut bits: u64, mut mask: u64) -> u64 {
    if mask == u64::MAX {
        return bits;
    }
    let mut word = 0;
    while mask != 0 {
        let lowest = mask.isolate_lowest_one();
        word |= lowest & (bits & 1).wrapping_neg();
        bits >>= 1;
        mask &= mask - 1;
    }
    word
}

/// Software `pext`: the bits of `bits` at the set bits of `mask`, packed low.
fn extract(bits: u64, mut mask: u64) -> u64 {
    if mask == u64::MAX {
        return bits;
    }
    let mut word = 0;
    let mut k = 0;
    while mask != 0 {
        word |= ((bits >> mask.trailing_zeros()) & 1) << k;
        k += 1;
        mask &= mask - 1;
    }
    word
}

fn low_bits(n: u32) -> u64 {
    if n >= 64 { u64::MAX } else { (1 << n) - 1 }
}

/// Reads the bits of a bitmap in order, any number up to 64 at a time.
struct BitReader<'a> {
    chunks: BitChunks<'a, u64>,
    remainder: u64,
    buffer: u128,
    buffered: u32,
}

impl<'a> BitReader<'a> {
    fn new(bitmap: &'a Bitmap) -> Self {
        let chunks = bitmap.chunks::<u64>();
        let remainder = chunks.remainder();
        Self {
            chunks,
            remainder,
            buffer: 0,
            buffered: 0,
        }
    }

    #[inline(always)]
    fn take(&mut self, n: u32) -> u64 {
        if self.buffered < n {
            let next = self.chunks.next().unwrap_or(self.remainder);
            self.buffer |= (next as u128) << self.buffered;
            self.buffered += 64;
        }
        let bits = self.buffer as u64 & low_bits(n);
        self.buffer >>= n;
        self.buffered -= n;
        bits
    }
}

/// Appends up to 64 bits at a time to a new bitmap.
struct BitWriter {
    bytes: Vec<u8>,
    buffer: u128,
    buffered: u32,
    len: usize,
}

impl BitWriter {
    fn with_capacity(len: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(len.div_ceil(64) * 8),
            buffer: 0,
            buffered: 0,
            len: 0,
        }
    }

    /// Appends the low `n` bits of `bits`; the others must be unset.
    #[inline(always)]
    fn push(&mut self, bits: u64, n: u32) {
        self.buffer |= (bits as u128) << self.buffered;
        self.buffered += n;
        self.len += n as usize;
        if self.buffered >= 64 {
            self.bytes
                .extend_from_slice(&(self.buffer as u64).to_ne_bytes());
            self.buffer >>= 64;
            self.buffered -= 64;
        }
    }

    fn finish(mut self) -> Bitmap {
        if self.buffered > 0 {
            self.bytes
                .extend_from_slice(&(self.buffer as u64).to_ne_bytes());
        }
        Bitmap::from_u8_vec(self.bytes, self.len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The software fallback, which `expand` and `compress` skip on CPUs with BMI2.
    #[test]
    fn test_software_deposit_and_extract() {
        let outer: Bitmap = (0..1000)
            .map(|i| i < 200 || (i >= 400 && i % 3 == 0))
            .collect::<Bitmap>()
            .sliced(3, 990);
        let inner: Bitmap = (0..outer.true_count()).map(|i| i % 5 != 0).collect();
        let mut rest = inner.iter();
        let expected: Bitmap = outer
            .iter()
            .map(|set| set && rest.next().unwrap())
            .collect();

        let expanded = expand_with(&outer, &inner, deposit);
        assert_eq!(expanded, expected);
        assert_eq!(compress_with(&outer, &expanded, extract), inner);
    }
}
