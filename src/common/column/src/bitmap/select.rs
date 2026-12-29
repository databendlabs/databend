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
    if has_fast_bmi2() {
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
    if has_fast_bmi2() {
        // SAFETY: the CPU supports BMI2.
        return unsafe { compress_bmi2(outer, bitmap) };
    }
    compress_with(outer, bitmap, extract)
}

/// Whether the CPU has BMI2 with `pdep`/`pext` in hardware. AMD CPUs before Zen 3 (family
/// 0x19) report BMI2 but run `pdep`/`pext` in microcode, taking longer the more bits the mask
/// sets, so they take the software path.
#[cfg(target_arch = "x86_64")]
fn has_fast_bmi2() -> bool {
    use std::arch::x86_64::__cpuid;
    use std::sync::LazyLock;

    static FAST_BMI2: LazyLock<bool> = LazyLock::new(|| {
        if !std::arch::is_x86_feature_detected!("bmi2") {
            return false;
        }
        let vendor = __cpuid(0);
        let vendor = [vendor.ebx, vendor.edx, vendor.ecx];
        let amd = [*b"Auth", *b"enti", *b"cAMD"].map(u32::from_le_bytes);
        let hygon = [*b"Hygo", *b"nGen", *b"uine"].map(u32::from_le_bytes);
        if vendor != amd && vendor != hygon {
            return true;
        }
        let signature = __cpuid(1).eax;
        let family = (signature >> 8) & 0xf;
        let family = if family == 0xf {
            family + ((signature >> 20) & 0xff)
        } else {
            family
        };
        family >= 0x19
    });
    *FAST_BMI2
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
    // Keep only the bytes of the rows, as the other bitmap builders do.
    bytes.truncate(outer.len().div_ceil(8));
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
fn deposit(bits: u64, mask: u64) -> u64 {
    let mut word = 0;
    if by_runs(mask) {
        let mut k = 0;
        for_each_run(mask, |start, len| {
            word |= ((bits >> k) & low_bits(len)) << start;
            k += len;
        });
    } else {
        let (mut bits, mut mask) = (bits, mask);
        while mask != 0 {
            word |= mask.isolate_lowest_one() & (bits & 1).wrapping_neg();
            bits >>= 1;
            mask &= mask - 1;
        }
    }
    word
}

/// Software `pext`: the bits of `bits` at the set bits of `mask`, packed low.
fn extract(bits: u64, mask: u64) -> u64 {
    let mut word = 0;
    let mut k = 0;
    if by_runs(mask) {
        for_each_run(mask, |start, len| {
            word |= ((bits >> start) & low_bits(len)) << k;
            k += len;
        });
    } else {
        let mut mask = mask;
        while mask != 0 {
            word |= ((bits >> mask.trailing_zeros()) & 1) << k;
            k += 1;
            mask &= mask - 1;
        }
    }
    word
}

/// Whether to move the set bits of `mask` a run at a time rather than one at a time: a run
/// takes about three times as long as a bit, and a word has at most 32 runs.
#[inline(always)]
fn by_runs(mask: u64) -> bool {
    let runs = (mask & !(mask << 1)).count_ones();
    runs * 3 < mask.count_ones()
}

/// Calls `f(start, len)` for each run of set bits of `mask`, from the lowest one up.
#[inline(always)]
fn for_each_run(mut mask: u64, mut f: impl FnMut(u32, u32)) {
    while mask != 0 {
        let start = mask.trailing_zeros();
        let len = (mask >> start).trailing_ones();
        f(start, len);
        // Adding the lowest set bit carries through the run and clears it.
        mask &= mask.wrapping_add(1 << start);
    }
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
        // Keep only the bytes of the rows, as the other bitmap builders do.
        self.bytes.truncate(self.len.div_ceil(8));
        Bitmap::from_u8_vec(self.bytes, self.len)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn naive_deposit(bits: u64, mask: u64) -> u64 {
        (0..64)
            .filter(|i| mask >> i & 1 == 1)
            .enumerate()
            .fold(0, |word, (k, i)| word | (bits >> k & 1) << i)
    }

    fn naive_extract(bits: u64, mask: u64) -> u64 {
        (0..64)
            .filter(|i| mask >> i & 1 == 1)
            .enumerate()
            .fold(0, |word, (k, i)| word | (bits >> i & 1) << k)
    }

    /// A word that sets a single run of bits.
    fn run() -> impl Strategy<Value = u64> {
        (0..64u32, 1..=64u32).prop_map(|(start, len)| low_bits(len) << start)
    }

    /// A word that sets about 1/8, 1/4, 1/2, 3/4 or 7/8 of its bits, none or all of them, or
    /// a few runs of them.
    fn mask() -> impl Strategy<Value = u64> {
        prop_oneof![
            Just(0),
            Just(u64::MAX),
            any::<u64>(),
            any::<(u64, u64)>().prop_map(|(a, b)| a & b),
            any::<(u64, u64)>().prop_map(|(a, b)| a | b),
            any::<(u64, u64, u64)>().prop_map(|(a, b, c)| a & b & c),
            any::<(u64, u64, u64)>().prop_map(|(a, b, c)| a | b | c),
            run(),
            (run(), run(), run()).prop_map(|(a, b, c)| a | b | c),
        ]
    }

    /// A bitmap of `len` rows, a random share of them set, sliced at a random offset.
    fn bitmap(len: usize) -> impl Strategy<Value = Bitmap> {
        (0..=100u32, 0..8usize).prop_flat_map(move |(density, offset)| {
            prop::collection::vec(0..100u32, len + offset).prop_map(move |rows| {
                let bitmap: Bitmap = rows.into_iter().map(|row| row < density).collect();
                bitmap.sliced(offset, len)
            })
        })
    }

    /// A sliced `outer`, a sliced bitmap of `outer.true_count()` bits and one of `outer.len()`.
    fn outer_inner_and_rows() -> impl Strategy<Value = (Bitmap, Bitmap, Bitmap)> {
        (1..1000usize).prop_flat_map(bitmap).prop_flat_map(|outer| {
            let (n, len) = (outer.true_count(), outer.len());
            (Just(outer), bitmap(n), bitmap(len))
        })
    }

    // The software fallback, which `expand` and `compress` skip on CPUs with fast BMI2.
    proptest! {
        #[test]
        #[cfg_attr(miri, ignore)] // miri and proptest do not work well :(
        fn deposit_matches_naive(bits in any::<u64>(), mask in mask()) {
            prop_assert_eq!(deposit(bits, mask), naive_deposit(bits, mask));
        }

        #[test]
        #[cfg_attr(miri, ignore)] // miri and proptest do not work well :(
        fn extract_matches_naive(bits in any::<u64>(), mask in mask()) {
            prop_assert_eq!(extract(bits, mask), naive_extract(bits, mask));
        }

        #[test]
        #[cfg_attr(miri, ignore)] // miri and proptest do not work well :(
        fn software_expand_and_compress((outer, inner, rows) in outer_inner_and_rows()) {
            let mut rest = inner.iter();
            let expected: Bitmap = outer
                .iter()
                .map(|set| set && rest.next().unwrap())
                .collect();
            let expanded = expand_with(&outer, &inner, deposit);
            prop_assert_eq!(&expanded, &expected);
            prop_assert_eq!(expanded.null_count(), expected.null_count());
            let compressed = compress_with(&outer, &expanded, extract);
            prop_assert_eq!(&compressed, &inner);
            prop_assert_eq!(compressed.null_count(), inner.null_count());

            let expected: Bitmap = outer
                .iter()
                .zip(rows.iter())
                .filter_map(|(set, bit)| set.then_some(bit))
                .collect();
            let compressed = compress_with(&outer, &rows, extract);
            prop_assert_eq!(&compressed, &expected);
            prop_assert_eq!(compressed.null_count(), expected.null_count());

            // The buffers hold only the bytes of the rows.
            for bitmap in [expanded, compressed] {
                let (bytes, _, len, _) = bitmap.into_inner();
                prop_assert_eq!(bytes.len(), len.div_ceil(8));
            }
        }
    }
}
