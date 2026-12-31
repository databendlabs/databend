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

//! Exact dense integer bitmap and 2-level compressed bitmap summary runtime filter.
//!
//! For single-column non-null-equal integer, Date, or Timestamp join keys whose value span is
//! compact enough, this filter replaces hash-table probing (`HashJoinExactKeyFilter`) with a
//! zero-hashing, 100%-exact bitmap in one of three tiers:
//!
//! 1. **Direct** (`< 4 MiB` raw bits, or `>= 4 MiB` with `> 75%` non-empty 32-key groups):
//!    Direct `Vec<u64>` bitset probed with a branchless 64-row word-packed loop.
//! 2. **Summary** (`>= 4 MiB` raw bits, non-empty 32-key groups `<= 75%`, and either `> 50%`
//!    non-empty or compressed halves `> 24 MiB`):
//!    2-level `groups` (1 bit per 32 keys, L2/L3-resident) + full `bits`; only probes `bits`
//!    on summary hits.
//! 3. **Compact** (`>= 4 MiB` raw bits, non-empty 32-key groups `<= 50%`, compressed halves
//!    `<= 24 MiB`):
//!    `groups` + prefix popcount `ranks` + packed non-empty 32-bit `halves` (`<= 24 MiB`,
//!    L3-resident), dropping the raw bitset entirely while staying 100% exact.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::runtime_filter_info::ExactKeyFilter;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::utils::SlicesIterator;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::types::DataType;
use databend_common_expression::types::EncodedColumn;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::encoded::DictColumn;
use databend_common_expression::types::encoded::ForColumn;
use databend_common_expression::types::encoded::NarrowBuffer;

use crate::pipelines::processors::transforms::hash_join::hybrid::HybridHashJoinState;

/// Maximum integer value span covered by an exact bitmap (`2^30` values = `128 MiB` raw bits).
/// Covers SF100 `l_orderkey` (`600M` values = `75 MiB` raw, compressed to `<= 24 MiB`).
pub const MAX_BITMAP_SPAN: u128 = 1u128 << 30;

/// Maximum raw bits per build row (`256` bits = `32` bytes/row transiently, smaller than a
/// hash table entry + bucket, and compresses down to ~5–6 bytes/row in Tier 3).
pub const MAX_BITS_PER_BUILD_ROW: u128 = 256;

/// Small-span allowance (`1M` bits = `128 KiB` raw) so narrow ranges always qualify.
pub const MIN_FREE_SPAN: u128 = 1u128 << 20;

/// Word count (`524_288 * 8 = 4 MiB`) above which 2-level summary / compact halves are built.
pub const SUMMARY_MIN_WORDS: usize = 1 << 19;

/// Maximum packed non-empty 32-bit half-words (`6M * 4 = 24 MiB`), keeping Tier 3 L3-resident.
pub const MOST_HALVES: usize = 6 << 20;

/// Maximum build rows retained for local bitmap construction before aborting to bound memory.
const MAX_BITMAP_BUILD_ROWS: usize = 32_000_000;

/// Minimum rows or bitmap words before fanning out parallel build tasks on `GlobalQueryRuntime`.
const PARALLEL_MIN_ROWS: usize = 65_536;
const PARALLEL_MIN_WORDS: usize = 65_536;
const MAX_BUILD_WORKERS: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntKeyKind {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Date,
    Timestamp,
    TimestampNtz,
}

impl IntKeyKind {
    pub fn from_data_type(ty: &DataType) -> Option<Self> {
        match ty.remove_nullable() {
            DataType::Number(NumberDataType::Int8) => Some(Self::Int8),
            DataType::Number(NumberDataType::Int16) => Some(Self::Int16),
            DataType::Number(NumberDataType::Int32) => Some(Self::Int32),
            DataType::Number(NumberDataType::Int64) => Some(Self::Int64),
            DataType::Number(NumberDataType::UInt8) => Some(Self::UInt8),
            DataType::Number(NumberDataType::UInt16) => Some(Self::UInt16),
            DataType::Number(NumberDataType::UInt32) => Some(Self::UInt32),
            DataType::Number(NumberDataType::UInt64) => Some(Self::UInt64),
            DataType::Date => Some(Self::Date),
            DataType::Timestamp => Some(Self::Timestamp),
            DataType::TimestampNtz => Some(Self::TimestampNtz),
            _ => None,
        }
    }
}

/// Checks whether `[min, max]` over `non_null_rows` keys qualifies for an exact integer bitmap.
#[inline]
pub fn is_span_eligible(min: i128, max: i128, non_null_rows: usize) -> bool {
    if non_null_rows == 0 || min > max {
        return false;
    }
    let span = (max - min) as u128 + 1;
    let budget = (non_null_rows as u128)
        .saturating_mul(MAX_BITS_PER_BUILD_ROW)
        .saturating_add(MIN_FREE_SPAN);
    span <= MAX_BITMAP_SPAN && span <= budget
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BitmapTier {
    Empty,
    Direct,
    Summary,
    Compact,
}

enum BitmapRepr {
    /// All build keys were NULL (or no build rows). Matches nothing.
    Empty,
    /// Tier 1: Direct bitset (`< 4 MiB`, or `> 75%` of 32-key groups non-empty).
    Direct { bits: Vec<u64> },
    /// Tier 2: 2-level summary (`groups`: 1 bit per 32 keys) + full `bits`.
    Summary { groups: Vec<u64>, bits: Vec<u64> },
    /// Tier 3: L3-resident compressed non-empty 32-bit half-words (`<= 24 MiB`), no raw `bits`.
    Compact {
        groups: Vec<u64>,
        ranks: Vec<u32>,
        halves: Vec<u32>,
    },
}

pub struct IntegerBitmapFilter {
    kind: IntKeyKind,
    min: i128,
    max: i128,
    /// Low 64 bits of `min` (two's-complement for signed, exact value for unsigned).
    min_bits: u64,
    /// `max - min` (guaranteed `< MAX_BITMAP_SPAN < 2^30`).
    far: u64,
    repr: BitmapRepr,
}

impl IntegerBitmapFilter {
    pub fn empty(kind: IntKeyKind) -> Self {
        Self {
            kind,
            min: 0,
            max: -1,
            min_bits: 0,
            far: 0,
            repr: BitmapRepr::Empty,
        }
    }

    pub fn tier(&self) -> BitmapTier {
        match &self.repr {
            BitmapRepr::Empty => BitmapTier::Empty,
            BitmapRepr::Direct { .. } => BitmapTier::Direct,
            BitmapRepr::Summary { .. } => BitmapTier::Summary,
            BitmapRepr::Compact { .. } => BitmapTier::Compact,
        }
    }

    pub fn memory_bytes(&self) -> usize {
        match &self.repr {
            BitmapRepr::Empty => 0,
            BitmapRepr::Direct { bits } => bits.len() * size_of::<u64>(),
            BitmapRepr::Summary { groups, bits } => (groups.len() + bits.len()) * size_of::<u64>(),
            BitmapRepr::Compact {
                groups,
                ranks,
                halves,
            } => groups.len() * size_of::<u64>() + (ranks.len() + halves.len()) * size_of::<u32>(),
        }
    }

    /// Synchronously builds an [`IntegerBitmapFilter`] from build key columns.
    /// Returns `Ok(None)` when the key span does not qualify for an exact bitmap.
    #[cfg(test)]
    pub fn try_build_from_columns(kind: IntKeyKind, columns: &[Column]) -> Result<Option<Self>> {
        GlobalIORuntime::debug_assert_not_on_io_runtime("exact bitmap runtime filter build");
        let mut bounds = BitmapBounds::default();
        for col in columns {
            bounds.update_column(kind, col)?;
        }
        if bounds.total_rows == 0 {
            return Ok(None);
        }
        if bounds.non_null_rows == 0 {
            return Ok(Some(Self::empty(kind)));
        }
        if !is_span_eligible(bounds.min, bounds.max, bounds.non_null_rows) {
            return Ok(None);
        }
        Ok(Some(Self::build_sync(
            kind, bounds.min, bounds.max, columns,
        )?))
    }

    fn build_sync(kind: IntKeyKind, min: i128, max: i128, columns: &[Column]) -> Result<Self> {
        let min_bits = min as u64;
        let far = (max - min) as u64;
        let num_words = (far as usize / 64) + 1;
        let mut bits = vec![0u64; num_words];
        for col in columns {
            set_column_bits_seq(kind, col, None, min, min_bits, far, &mut bits)?;
        }
        let repr = finalize_repr_sync(bits);
        Ok(Self {
            kind,
            min,
            max,
            min_bits,
            far,
            repr,
        })
    }

    /// Builds an [`IntegerBitmapFilter`] asynchronously on `GlobalQueryRuntime` so CPU work
    /// stays off `GlobalIORuntime`.
    pub async fn build_async(
        kind: IntKeyKind,
        min: i128,
        max: i128,
        non_null_rows: usize,
        columns: Vec<Column>,
        max_threads: usize,
    ) -> Result<Self> {
        if non_null_rows == 0 {
            return Ok(Self::empty(kind));
        }
        let min_bits = min as u64;
        let far = (max - min) as u64;
        let num_words = (far as usize / 64) + 1;
        let workers = max_threads.clamp(1, MAX_BUILD_WORKERS);

        if workers <= 1 || (non_null_rows < PARALLEL_MIN_ROWS && num_words < PARALLEL_MIN_WORDS) {
            return GlobalQueryRuntime::run("bitmap_rf_build_sync", async move {
                Self::build_sync(kind, min, max, &columns)
            })
            .await;
        }

        // Step 1: Allocate zeroed atomic bitset and populate in parallel on `GlobalQueryRuntime`.
        let bits = GlobalQueryRuntime::run("bitmap_rf_alloc", async move {
            Ok(Arc::new(alloc_zeroed_atomic_u64(num_words)))
        })
        .await?;

        let columns = Arc::new(columns);
        let col_ranges = partition_columns(&columns, workers);
        let fill_tasks = col_ranges.into_iter().map(|(start, end)| {
            let columns = columns.clone();
            let bits = bits.clone();
            async move {
                for col in &columns[start..end] {
                    set_column_bits_atomic(kind, col, None, min, min_bits, far, &bits)?;
                }
                Ok(())
            }
        });
        GlobalQueryRuntime::run_all("bitmap_rf_fill", fill_tasks).await?;
        drop(columns);

        let bits = Arc::new(into_u64_vec(
            Arc::try_unwrap(bits)
                .expect("all bitmap_rf_fill workers finished before unwrapping bits"),
        ));

        // Step 2: Tier 1 when raw bitmap fits within 4 MiB.
        if num_words < SUMMARY_MIN_WORDS {
            let bits = Arc::try_unwrap(bits).expect("unique owner of bits");
            return Ok(Self {
                kind,
                min,
                max,
                min_bits,
                far,
                repr: BitmapRepr::Direct { bits },
            });
        }

        // Step 3: Build 2-level summary `groups` (1 bit per 32 keys) in parallel.
        let num_group_words = num_words.div_ceil(32);
        let group_workers = workers.min(num_group_words.max(1));
        let gw_chunk = num_group_words.div_ceil(group_workers);
        let group_tasks = (0..num_group_words).step_by(gw_chunk).map(|gw_start| {
            let gw_end = (gw_start + gw_chunk).min(num_group_words);
            let bits = bits.clone();
            async move { Ok(build_groups_range(&bits, gw_start, gw_end)) }
        });
        let group_parts = GlobalQueryRuntime::run_all("bitmap_rf_groups", group_tasks).await?;

        let (groups, non_empty_groups) =
            GlobalQueryRuntime::run("bitmap_rf_concat_groups", async move {
                let mut groups = Vec::with_capacity(num_group_words);
                let mut non_empty = 0usize;
                for (part, count) in group_parts {
                    groups.extend_from_slice(&part);
                    non_empty += count;
                }
                Ok((groups, non_empty))
            })
            .await?;

        // > 75% of 32-key groups occupied -> summary adds overhead without enough skips.
        if non_empty_groups.saturating_mul(2) > num_words.saturating_mul(3) {
            let bits = Arc::try_unwrap(bits).expect("unique owner of bits");
            return Ok(Self {
                kind,
                min,
                max,
                min_bits,
                far,
                repr: BitmapRepr::Direct { bits },
            });
        }

        // Tier 2 when > 50% of groups occupied or packed halves exceed 24 MiB L3 budget.
        if non_empty_groups > num_words || non_empty_groups > MOST_HALVES {
            let bits = Arc::try_unwrap(bits).expect("unique owner of bits");
            return Ok(Self {
                kind,
                min,
                max,
                min_bits,
                far,
                repr: BitmapRepr::Summary { groups, bits },
            });
        }

        // Step 4: Tier 3 (`Compact`): prefix popcount `ranks` + parallel packed non-empty `halves`.
        let (groups, ranks, halves) = GlobalQueryRuntime::run("bitmap_rf_ranks", async move {
            let ranks = build_ranks(&groups);
            let halves = Arc::new(alloc_zeroed_atomic_u32(non_empty_groups));
            Ok((Arc::new(groups), Arc::new(ranks), halves))
        })
        .await?;

        let half_tasks = (0..num_group_words).step_by(gw_chunk).map(|gw_start| {
            let gw_end = (gw_start + gw_chunk).min(num_group_words);
            let bits = bits.clone();
            let groups = groups.clone();
            let ranks = ranks.clone();
            let halves = halves.clone();
            async move {
                fill_halves_range(&bits, &groups, &ranks, gw_start, gw_end, &halves);
                Ok(())
            }
        });
        GlobalQueryRuntime::run_all("bitmap_rf_halves", half_tasks).await?;

        // Drop raw `bits` immediately; Compact representation is 100% exact on its own.
        drop(bits);
        let groups = Arc::try_unwrap(groups).expect("unique owner of groups");
        let ranks = Arc::try_unwrap(ranks).expect("unique owner of ranks");
        let halves = into_u32_vec(Arc::try_unwrap(halves).expect("unique owner of halves"));

        Ok(Self {
            kind,
            min,
            max,
            min_bits,
            far,
            repr: BitmapRepr::Compact {
                groups,
                ranks,
                halves,
            },
        })
    }

    /// Evaluates the bitmap on a single column (plain, Nullable, Null, For, or Dict).
    pub fn filter_column(&self, col: &Column) -> Result<Bitmap> {
        let n = col.len();
        if n == 0 {
            return Ok(Bitmap::new());
        }
        if matches!(self.repr, BitmapRepr::Empty) {
            return Ok(Bitmap::new_constant(false, n));
        }
        self.eval_column(col, n)
    }

    fn eval_column(&self, col: &Column, n: usize) -> Result<Bitmap> {
        match col {
            Column::Null { .. } => Ok(Bitmap::new_constant(false, n)),
            Column::Nullable(nullable) => {
                let validity = nullable.validity();
                let null_count = validity.null_count();
                if null_count == n {
                    return Ok(Bitmap::new_constant(false, n));
                }
                let inner = self.eval_non_null(nullable.column(), n)?;
                if null_count == 0 {
                    Ok(inner)
                } else {
                    Ok(&inner & validity)
                }
            }
            other => self.eval_non_null(other, n),
        }
    }

    fn eval_non_null(&self, col: &Column, n: usize) -> Result<Bitmap> {
        if let Column::Encoded(encoded) = col {
            return match encoded.as_ref() {
                EncodedColumn::For(for_col) => self.eval_for(for_col),
                EncodedColumn::Dict(dict_col) => self.eval_dict(dict_col),
            };
        }
        match (self.kind, col) {
            (IntKeyKind::Int8, Column::Number(NumberColumn::Int8(buf))) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v as i64 as u64))
            }
            (IntKeyKind::Int16, Column::Number(NumberColumn::Int16(buf))) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v as i64 as u64))
            }
            (IntKeyKind::Int32, Column::Number(NumberColumn::Int32(buf))) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v as i64 as u64))
            }
            (IntKeyKind::Int64, Column::Number(NumberColumn::Int64(buf))) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v as u64))
            }
            (IntKeyKind::UInt8, Column::Number(NumberColumn::UInt8(buf))) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v as u64))
            }
            (IntKeyKind::UInt16, Column::Number(NumberColumn::UInt16(buf))) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v as u64))
            }
            (IntKeyKind::UInt32, Column::Number(NumberColumn::UInt32(buf))) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v as u64))
            }
            (IntKeyKind::UInt64, Column::Number(NumberColumn::UInt64(buf))) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v))
            }
            (IntKeyKind::Date, Column::Date(buf)) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v as i64 as u64))
            }
            (IntKeyKind::Timestamp, Column::Timestamp(buf)) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v as u64))
            }
            (IntKeyKind::TimestampNtz, Column::TimestampNtz(buf)) => {
                Ok(self.eval_slice(buf.as_slice(), |v| v as u64))
            }
            _ => Err(ErrorCode::Internal(format!(
                "IntegerBitmapFilter type mismatch: expected {:?}, got {:?} (len={n})",
                self.kind,
                col.data_type()
            ))),
        }
    }

    fn eval_slice<T: Copy>(&self, slice: &[T], to_u64: impl Fn(T) -> u64 + Copy) -> Bitmap {
        let n = slice.len();
        let min_bits = self.min_bits;
        let far = self.far;
        match &self.repr {
            BitmapRepr::Empty => Bitmap::new_constant(false, n),
            BitmapRepr::Direct { bits } => {
                debug_assert!(!bits.is_empty());
                pack_words(n, |w_start, w_len| {
                    eval_direct_chunk(
                        &slice[w_start..w_start + w_len],
                        bits,
                        min_bits,
                        far,
                        to_u64,
                    )
                })
            }
            BitmapRepr::Summary { groups, bits } => {
                debug_assert!(!groups.is_empty() && !bits.is_empty());
                pack_words(n, |w_start, w_len| {
                    eval_summary_chunk(
                        &slice[w_start..w_start + w_len],
                        groups,
                        bits,
                        min_bits,
                        far,
                        to_u64,
                    )
                })
            }
            BitmapRepr::Compact {
                groups,
                ranks,
                halves,
            } => {
                debug_assert!(!groups.is_empty() && !halves.is_empty());
                pack_words(n, |w_start, w_len| {
                    eval_compact_chunk(
                        &slice[w_start..w_start + w_len],
                        groups,
                        ranks,
                        halves,
                        min_bits,
                        far,
                        to_u64,
                    )
                })
            }
        }
    }

    /// Evaluates a Frame-of-Reference encoded column directly on `base + delta` without decoding.
    fn eval_for(&self, for_col: &ForColumn) -> Result<Bitmap> {
        if IntKeyKind::from_data_type(for_col.data_type()) != Some(self.kind) {
            return Err(ErrorCode::Internal(format!(
                "IntegerBitmapFilter FOR type mismatch: expected {:?}, got {:?}",
                self.kind,
                for_col.data_type()
            )));
        }
        let n = for_col.len();
        if n == 0 {
            return Ok(Bitmap::new());
        }
        // Fast whole-column range rejection in O(1).
        if for_col.raw_max() < self.min || for_col.raw_min() > self.max {
            return Ok(Bitmap::new_constant(false, n));
        }

        let base_rel = for_col.base() - self.min;
        let (delta_lo, off_at_lo, delta_hi) = if base_rel < 0 {
            let d_lo = (-base_rel) as u64;
            let d_hi = (self.max - for_col.base()).min(u64::MAX as i128) as u64;
            (d_lo, 0u64, d_hi)
        } else {
            let o_lo = base_rel as u64;
            let d_hi = self.far - o_lo;
            (0u64, o_lo, d_hi)
        };
        let d_span = delta_hi - delta_lo;

        let bm = match for_col.deltas() {
            NarrowBuffer::U8(buf) => {
                self.eval_for_slice(buf.as_slice(), delta_lo, d_span, off_at_lo, |d| d as u64)
            }
            NarrowBuffer::U16(buf) => {
                self.eval_for_slice(buf.as_slice(), delta_lo, d_span, off_at_lo, |d| d as u64)
            }
            NarrowBuffer::U32(buf) => {
                self.eval_for_slice(buf.as_slice(), delta_lo, d_span, off_at_lo, |d| d as u64)
            }
            NarrowBuffer::U64(buf) => {
                self.eval_for_slice(buf.as_slice(), delta_lo, d_span, off_at_lo, |d| d)
            }
        };
        Ok(bm)
    }

    fn eval_for_slice<D: Copy>(
        &self,
        deltas: &[D],
        delta_lo: u64,
        d_span: u64,
        off_at_lo: u64,
        widen: impl Fn(D) -> u64 + Copy,
    ) -> Bitmap {
        let n = deltas.len();
        match &self.repr {
            BitmapRepr::Empty => Bitmap::new_constant(false, n),
            BitmapRepr::Direct { bits } => {
                debug_assert!(!bits.is_empty());
                pack_words(n, |w_start, w_len| {
                    let chunk = &deltas[w_start..w_start + w_len];
                    let mut word = 0u64;
                    for (bit, &d) in chunk.iter().enumerate() {
                        let d_rel = widen(d).wrapping_sub(delta_lo);
                        let inside = d_rel <= d_span;
                        let idx = if inside {
                            d_rel.wrapping_add(off_at_lo) as usize
                        } else {
                            0
                        };
                        let hit = (inside as u64)
                            & ((unsafe { *bits.get_unchecked(idx >> 6) } >> (idx & 63)) & 1);
                        word |= hit << bit;
                    }
                    word
                })
            }
            BitmapRepr::Summary { groups, bits } => {
                debug_assert!(!groups.is_empty() && !bits.is_empty());
                pack_words(n, |w_start, w_len| {
                    let chunk = &deltas[w_start..w_start + w_len];
                    let mut near_mask = 0u64;
                    for (bit, &d) in chunk.iter().enumerate() {
                        let d_rel = widen(d).wrapping_sub(delta_lo);
                        let inside = d_rel <= d_span;
                        let g = if inside {
                            (d_rel.wrapping_add(off_at_lo) >> 5) as usize
                        } else {
                            0
                        };
                        let near = (inside as u64)
                            & ((unsafe { *groups.get_unchecked(g >> 6) } >> (g & 63)) & 1);
                        near_mask |= near << bit;
                    }
                    let mut word = 0u64;
                    while near_mask != 0 {
                        let bit = near_mask.trailing_zeros() as usize;
                        near_mask &= near_mask - 1;
                        let d_rel =
                            widen(unsafe { *chunk.get_unchecked(bit) }).wrapping_sub(delta_lo);
                        let off = d_rel.wrapping_add(off_at_lo) as usize;
                        let hit = (unsafe { *bits.get_unchecked(off >> 6) } >> (off & 63)) & 1;
                        word |= hit << bit;
                    }
                    word
                })
            }
            BitmapRepr::Compact {
                groups,
                ranks,
                halves,
            } => {
                debug_assert!(!groups.is_empty() && !halves.is_empty());
                pack_words(n, |w_start, w_len| {
                    let chunk = &deltas[w_start..w_start + w_len];
                    let mut near_mask = 0u64;
                    for (bit, &d) in chunk.iter().enumerate() {
                        let d_rel = widen(d).wrapping_sub(delta_lo);
                        let inside = d_rel <= d_span;
                        let g = if inside {
                            (d_rel.wrapping_add(off_at_lo) >> 5) as usize
                        } else {
                            0
                        };
                        let near = (inside as u64)
                            & ((unsafe { *groups.get_unchecked(g >> 6) } >> (g & 63)) & 1);
                        near_mask |= near << bit;
                    }
                    let mut word = 0u64;
                    while near_mask != 0 {
                        let bit = near_mask.trailing_zeros() as usize;
                        near_mask &= near_mask - 1;
                        let d_rel =
                            widen(unsafe { *chunk.get_unchecked(bit) }).wrapping_sub(delta_lo);
                        let off = d_rel.wrapping_add(off_at_lo) as usize;
                        let g = off >> 5;
                        let gw = g >> 6;
                        let gb = g & 63;
                        let gw_word = unsafe { *groups.get_unchecked(gw) };
                        let below = (gw_word & ((1u64 << gb) - 1)).count_ones();
                        let idx = unsafe { *ranks.get_unchecked(gw) } + below;
                        let half = unsafe { *halves.get_unchecked(idx as usize) };
                        word |= (((half >> (off & 31)) & 1) as u64) << bit;
                    }
                    word
                })
            }
        }
    }

    /// Evaluates a Dictionary-encoded column by probing `dict.values` once and gathering bits by key.
    fn eval_dict(&self, dict: &DictColumn) -> Result<Bitmap> {
        let n = dict.len();
        if n == 0 {
            return Ok(Bitmap::new());
        }
        let dict_hits = self.eval_column(&dict.values, dict.values.len())?;
        let dict_len = dict_hits.len();
        if dict_hits.null_count() == dict_len {
            return Ok(Bitmap::new_constant(false, n));
        }
        if dict_hits.null_count() == 0 {
            return Ok(Bitmap::new_constant(true, n));
        }
        let (hit_bytes, hit_off, _) = dict_hits.as_slice();
        let bm = match &dict.keys {
            NarrowBuffer::U8(buf) => {
                gather_dict_hits(buf.as_slice(), hit_bytes, hit_off, dict_len, |k| k as usize)
            }
            NarrowBuffer::U16(buf) => {
                gather_dict_hits(buf.as_slice(), hit_bytes, hit_off, dict_len, |k| k as usize)
            }
            NarrowBuffer::U32(buf) => {
                gather_dict_hits(buf.as_slice(), hit_bytes, hit_off, dict_len, |k| k as usize)
            }
            NarrowBuffer::U64(buf) => {
                gather_dict_hits(buf.as_slice(), hit_bytes, hit_off, dict_len, |k| k as usize)
            }
        };
        Ok(bm)
    }
}

impl ExactKeyFilter for IntegerBitmapFilter {
    fn filter_columns(&self, cols: &[Column], n: usize) -> Result<Bitmap> {
        GlobalIORuntime::debug_assert_not_on_io_runtime("exact bitmap runtime filter apply");
        if n == 0 {
            return Ok(Bitmap::new());
        }
        if cols.len() != 1 || cols[0].len() != n {
            return Err(ErrorCode::Internal(
                "IntegerBitmapFilter key arity or column length mismatch",
            ));
        }
        self.filter_column(&cols[0])
    }
}

#[inline(always)]
fn pack_words(n: usize, mut build_word: impl FnMut(usize, usize) -> u64) -> Bitmap {
    let mut out = vec![0u8; n.div_ceil(8)];
    let full_words = n / 64;
    for w in 0..full_words {
        let word = build_word(w * 64, 64);
        out[w * 8..w * 8 + 8].copy_from_slice(&word.to_le_bytes());
    }
    let tail_start = full_words * 64;
    if tail_start < n {
        let tail_len = n - tail_start;
        let word = build_word(tail_start, tail_len);
        let tail_bytes = tail_len.div_ceil(8);
        out[full_words * 8..full_words * 8 + tail_bytes]
            .copy_from_slice(&word.to_le_bytes()[..tail_bytes]);
    }
    Bitmap::try_new(out, n).expect("packed bitmap buffer matches length")
}

#[inline(always)]
fn eval_direct_chunk<T: Copy>(
    chunk: &[T],
    bits: &[u64],
    min_bits: u64,
    far: u64,
    to_u64: impl Fn(T) -> u64 + Copy,
) -> u64 {
    let mut word = 0u64;
    for (bit, &v) in chunk.iter().enumerate() {
        let off = to_u64(v).wrapping_sub(min_bits);
        let inside = off <= far;
        let idx = if inside { off as usize } else { 0 };
        let hit = (inside as u64) & ((unsafe { *bits.get_unchecked(idx >> 6) } >> (idx & 63)) & 1);
        word |= hit << bit;
    }
    word
}

#[inline(always)]
fn eval_summary_chunk<T: Copy>(
    chunk: &[T],
    groups: &[u64],
    bits: &[u64],
    min_bits: u64,
    far: u64,
    to_u64: impl Fn(T) -> u64 + Copy,
) -> u64 {
    let mut near_mask = 0u64;
    for (bit, &v) in chunk.iter().enumerate() {
        let off = to_u64(v).wrapping_sub(min_bits);
        let inside = off <= far;
        let g = if inside { (off >> 5) as usize } else { 0 };
        let near = (inside as u64) & ((unsafe { *groups.get_unchecked(g >> 6) } >> (g & 63)) & 1);
        near_mask |= near << bit;
    }
    let mut word = 0u64;
    while near_mask != 0 {
        let bit = near_mask.trailing_zeros() as usize;
        near_mask &= near_mask - 1;
        let off = to_u64(unsafe { *chunk.get_unchecked(bit) }).wrapping_sub(min_bits) as usize;
        let hit = (unsafe { *bits.get_unchecked(off >> 6) } >> (off & 63)) & 1;
        word |= hit << bit;
    }
    word
}

#[inline(always)]
fn eval_compact_chunk<T: Copy>(
    chunk: &[T],
    groups: &[u64],
    ranks: &[u32],
    halves: &[u32],
    min_bits: u64,
    far: u64,
    to_u64: impl Fn(T) -> u64 + Copy,
) -> u64 {
    let mut near_mask = 0u64;
    for (bit, &v) in chunk.iter().enumerate() {
        let off = to_u64(v).wrapping_sub(min_bits);
        let inside = off <= far;
        let g = if inside { (off >> 5) as usize } else { 0 };
        let near = (inside as u64) & ((unsafe { *groups.get_unchecked(g >> 6) } >> (g & 63)) & 1);
        near_mask |= near << bit;
    }
    let mut word = 0u64;
    while near_mask != 0 {
        let bit = near_mask.trailing_zeros() as usize;
        near_mask &= near_mask - 1;
        let off = to_u64(unsafe { *chunk.get_unchecked(bit) }).wrapping_sub(min_bits) as usize;
        let g = off >> 5;
        let gw = g >> 6;
        let gb = g & 63;
        let gw_word = unsafe { *groups.get_unchecked(gw) };
        let below = (gw_word & ((1u64 << gb) - 1)).count_ones();
        let idx = unsafe { *ranks.get_unchecked(gw) } + below;
        let half = unsafe { *halves.get_unchecked(idx as usize) };
        word |= (((half >> (off & 31)) & 1) as u64) << bit;
    }
    word
}

fn gather_dict_hits<K: Copy>(
    keys: &[K],
    hit_bytes: &[u8],
    hit_off: usize,
    dict_len: usize,
    to_usize: impl Fn(K) -> usize + Copy,
) -> Bitmap {
    pack_words(keys.len(), |w_start, w_len| {
        let chunk = &keys[w_start..w_start + w_len];
        let mut word = 0u64;
        for (bit, &k) in chunk.iter().enumerate() {
            let idx = to_usize(k);
            if idx < dict_len {
                let bit_idx = hit_off + idx;
                let hit = ((hit_bytes[bit_idx >> 3] >> (bit_idx & 7)) & 1) as u64;
                word |= hit << bit;
            }
        }
        word
    })
}

/// Shared build-side collector for an exact integer bitmap runtime filter.
///
/// Each `RuntimeFilterLocalBuilder` accumulates into a lock-free [`LocalBitmapCollector`] during
/// `Stage::Build` and flushes once in `finish()` before the build barrier.
///
/// Concurrency contract:
/// - `bounds` is mutated ONLY during `flush_local()` (before the `Stage::Build` barrier).
/// - `can_build_bitmap()` reads ONLY `aborted`, `hybrid_state.check_spilled()`, and `bounds`,
///   so all processors calling `should_defer_globalization_for_exact()` observe the exact same
///   result even if the leader drains `columns` concurrently.
pub struct BitmapBuildCollector {
    filter_index: usize,
    key_kind: IntKeyKind,
    hybrid_state: Option<Weak<HybridHashJoinState>>,
    collected_rows: AtomicUsize,
    aborted: AtomicBool,
    bounds: Mutex<BitmapBounds>,
    columns: Mutex<Vec<Column>>,
}

impl BitmapBuildCollector {
    pub fn new(
        filter_index: usize,
        key_kind: IntKeyKind,
        hybrid_state: Weak<HybridHashJoinState>,
    ) -> Self {
        Self {
            filter_index,
            key_kind,
            hybrid_state: Some(hybrid_state),
            collected_rows: AtomicUsize::new(0),
            aborted: AtomicBool::new(false),
            bounds: Mutex::new(BitmapBounds::default()),
            columns: Mutex::new(Vec::new()),
        }
    }

    #[cfg(test)]
    fn new_for_test(filter_index: usize, key_kind: IntKeyKind) -> Self {
        Self {
            filter_index,
            key_kind,
            hybrid_state: None,
            collected_rows: AtomicUsize::new(0),
            aborted: AtomicBool::new(false),
            bounds: Mutex::new(BitmapBounds::default()),
            columns: Mutex::new(Vec::new()),
        }
    }

    pub fn filter_index(&self) -> usize {
        self.filter_index
    }

    pub fn key_kind(&self) -> IntKeyKind {
        self.key_kind
    }

    pub fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    pub fn abort(&self) {
        if !self.aborted.swap(true, Ordering::AcqRel) {
            self.clear_columns();
        }
    }

    pub fn clear_columns(&self) {
        self.columns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    fn is_spilled(&self) -> bool {
        self.hybrid_state
            .as_ref()
            .is_some_and(|w| w.upgrade().is_none_or(|h| h.check_spilled()))
    }

    /// Reserves `rows` against the build-row budget and checks spill state.
    /// Returns `false` if bitmap collection should abort.
    fn try_reserve_rows(&self, rows: usize) -> bool {
        if self.aborted.load(Ordering::Relaxed) {
            return false;
        }
        let prev = self.collected_rows.fetch_add(rows, Ordering::Relaxed);
        if prev.saturating_add(rows) > MAX_BITMAP_BUILD_ROWS || self.is_spilled() {
            self.abort();
            return false;
        }
        true
    }

    fn flush_local(&self, local_bounds: BitmapBounds, local_columns: Vec<Column>) {
        if self.aborted.load(Ordering::Acquire) {
            return;
        }
        {
            let mut bounds = self.bounds.lock().unwrap_or_else(PoisonError::into_inner);
            bounds.merge(&local_bounds);
        }
        if !local_columns.is_empty() {
            let mut cols = self.columns.lock().unwrap_or_else(PoisonError::into_inner);
            if !self.aborted.load(Ordering::Acquire) {
                cols.extend(local_columns);
            }
        }
    }

    /// Pure read-only eligibility check safe to call concurrently from all join processors after
    /// the `Stage::Build` barrier.
    pub fn can_build_bitmap(&self, build_rows: usize) -> bool {
        if build_rows == 0 || self.aborted.load(Ordering::Acquire) || self.is_spilled() {
            return false;
        }
        let bounds = self.bounds.lock().unwrap_or_else(PoisonError::into_inner);
        if bounds.total_rows != build_rows {
            return false;
        }
        bounds.non_null_rows == 0 || is_span_eligible(bounds.min, bounds.max, bounds.non_null_rows)
    }

    /// Builds the [`IntegerBitmapFilter`] on `GlobalQueryRuntime`, consuming the retained columns.
    pub async fn build_async(&self, max_threads: usize) -> Result<Arc<IntegerBitmapFilter>> {
        let start = Instant::now();
        let (min, max, non_null_rows, total_rows) = {
            let bounds = self.bounds.lock().unwrap_or_else(PoisonError::into_inner);
            (
                bounds.min,
                bounds.max,
                bounds.non_null_rows,
                bounds.total_rows,
            )
        };
        let columns = {
            let mut cols = self.columns.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *cols)
        };
        let filter = IntegerBitmapFilter::build_async(
            self.key_kind,
            min,
            max,
            non_null_rows,
            columns,
            max_threads,
        )
        .await?;
        let span = if non_null_rows > 0 {
            (max - min) as u128 + 1
        } else {
            0
        };
        log::info!(
            "RUNTIME-FILTER: exact integer bitmap built: kind={:?}, tier={:?}, build_rows={}, non_null_rows={}, span={}, mem_bytes={}, elapsed={:?}",
            self.key_kind,
            filter.tier(),
            total_rows,
            non_null_rows,
            span,
            filter.memory_bytes(),
            start.elapsed(),
        );
        Ok(Arc::new(filter))
    }
}

/// Per-processor lock-free accumulator feeding a shared [`BitmapBuildCollector`].
pub struct LocalBitmapCollector {
    shared: Arc<BitmapBuildCollector>,
    bounds: BitmapBounds,
    columns: Vec<Column>,
    aborted: bool,
}

impl LocalBitmapCollector {
    pub fn new(shared: Arc<BitmapBuildCollector>) -> Self {
        Self {
            shared,
            bounds: BitmapBounds::default(),
            columns: Vec::new(),
            aborted: false,
        }
    }

    pub fn filter_index(&self) -> usize {
        self.shared.filter_index()
    }

    pub fn add_column(&mut self, column: &Column) -> Result<()> {
        if self.aborted {
            return Ok(());
        }
        if !self.shared.try_reserve_rows(column.len()) {
            self.aborted = true;
            self.columns.clear();
            return Ok(());
        }
        self.bounds.update_column(self.shared.key_kind(), column)?;
        if column.len() > 0 {
            self.columns.push(column.clone());
        }
        Ok(())
    }

    pub fn finish(self, disabled: bool) {
        if disabled {
            self.shared.abort();
            return;
        }
        if self.aborted || self.shared.is_aborted() {
            return;
        }
        self.shared.flush_local(self.bounds, self.columns);
    }
}

#[derive(Clone, Copy, Debug)]
struct BitmapBounds {
    min: i128,
    max: i128,
    non_null_rows: usize,
    total_rows: usize,
}

impl Default for BitmapBounds {
    fn default() -> Self {
        Self {
            min: i128::MAX,
            max: i128::MIN,
            non_null_rows: 0,
            total_rows: 0,
        }
    }
}

impl BitmapBounds {
    fn merge(&mut self, other: &Self) {
        self.total_rows += other.total_rows;
        if other.non_null_rows > 0 {
            if self.non_null_rows == 0 {
                self.min = other.min;
                self.max = other.max;
            } else {
                self.min = self.min.min(other.min);
                self.max = self.max.max(other.max);
            }
            self.non_null_rows += other.non_null_rows;
        }
    }

    fn update_range(&mut self, lo: i128, hi: i128, count: usize) {
        if count == 0 {
            return;
        }
        if self.non_null_rows == 0 {
            self.min = lo;
            self.max = hi;
        } else {
            self.min = self.min.min(lo);
            self.max = self.max.max(hi);
        }
        self.non_null_rows += count;
    }

    fn update_column(&mut self, kind: IntKeyKind, col: &Column) -> Result<()> {
        let len = col.len();
        self.total_rows += len;
        if len == 0 {
            return Ok(());
        }
        self.update_column_with_validity(kind, col, None)
    }

    fn update_column_with_validity(
        &mut self,
        kind: IntKeyKind,
        col: &Column,
        validity: Option<&Bitmap>,
    ) -> Result<()> {
        match col {
            Column::Null { .. } => Ok(()),
            Column::Nullable(nullable) => {
                let col_valid = nullable.validity();
                let null_count = col_valid.null_count();
                if null_count == col_valid.len() {
                    return Ok(());
                }
                match (validity, null_count == 0) {
                    (None, true) => self.update_column_with_validity(kind, nullable.column(), None),
                    (None, false) => {
                        self.update_column_with_validity(kind, nullable.column(), Some(col_valid))
                    }
                    (Some(outer), true) => {
                        self.update_column_with_validity(kind, nullable.column(), Some(outer))
                    }
                    (Some(outer), false) => {
                        let combined = outer & col_valid;
                        if combined.null_count() == combined.len() {
                            return Ok(());
                        }
                        self.update_column_with_validity(kind, nullable.column(), Some(&combined))
                    }
                }
            }
            Column::Encoded(enc) => match enc.as_ref() {
                EncodedColumn::For(for_col) => self.update_for(kind, for_col, validity),
                EncodedColumn::Dict(dict_col) => self.update_dict(kind, dict_col, validity),
            },
            _ => match (kind, col) {
                (IntKeyKind::Int8, Column::Number(NumberColumn::Int8(buf))) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                (IntKeyKind::Int16, Column::Number(NumberColumn::Int16(buf))) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                (IntKeyKind::Int32, Column::Number(NumberColumn::Int32(buf))) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                (IntKeyKind::Int64, Column::Number(NumberColumn::Int64(buf))) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                (IntKeyKind::UInt8, Column::Number(NumberColumn::UInt8(buf))) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                (IntKeyKind::UInt16, Column::Number(NumberColumn::UInt16(buf))) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                (IntKeyKind::UInt32, Column::Number(NumberColumn::UInt32(buf))) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                (IntKeyKind::UInt64, Column::Number(NumberColumn::UInt64(buf))) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                (IntKeyKind::Date, Column::Date(buf)) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                (IntKeyKind::Timestamp, Column::Timestamp(buf)) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                (IntKeyKind::TimestampNtz, Column::TimestampNtz(buf)) => {
                    self.update_slice(buf.as_slice(), validity, |v| v as i128);
                    Ok(())
                }
                _ => Err(ErrorCode::Internal(format!(
                    "BitmapBounds type mismatch: expected {:?}, got {:?}",
                    kind,
                    col.data_type()
                ))),
            },
        }
    }

    fn update_slice<T: Copy + Ord>(
        &mut self,
        slice: &[T],
        validity: Option<&Bitmap>,
        to_i128: impl Fn(T) -> i128,
    ) {
        match validity {
            None => {
                if let Some((lo, hi)) = slice_min_max(slice) {
                    self.update_range(to_i128(lo), to_i128(hi), slice.len());
                }
            }
            Some(valid) => {
                let mut count = 0usize;
                let mut acc: Option<(T, T)> = None;
                for (start, len) in SlicesIterator::new(valid) {
                    if let Some((lo, hi)) = slice_min_max(&slice[start..start + len]) {
                        acc = Some(match acc {
                            Some((cur_lo, cur_hi)) => (cur_lo.min(lo), cur_hi.max(hi)),
                            None => (lo, hi),
                        });
                        count += len;
                    }
                }
                if let Some((lo, hi)) = acc {
                    self.update_range(to_i128(lo), to_i128(hi), count);
                }
            }
        }
    }

    fn update_for(
        &mut self,
        kind: IntKeyKind,
        for_col: &ForColumn,
        validity: Option<&Bitmap>,
    ) -> Result<()> {
        if IntKeyKind::from_data_type(for_col.data_type()) != Some(kind) {
            return Err(ErrorCode::Internal(format!(
                "BitmapBounds FOR type mismatch: expected {:?}, got {:?}",
                kind,
                for_col.data_type()
            )));
        }
        let base = for_col.base();
        match validity {
            None => {
                if let Some((d_lo, d_hi)) = for_col.deltas().min_max() {
                    self.update_range(base + d_lo as i128, base + d_hi as i128, for_col.len());
                }
            }
            Some(valid) => {
                let (mut count, mut lo, mut hi) = (0usize, u64::MAX, 0u64);
                match for_col.deltas() {
                    NarrowBuffer::U8(b) => {
                        update_delta_min_max(b.as_slice(), valid, &mut lo, &mut hi, &mut count)
                    }
                    NarrowBuffer::U16(b) => {
                        update_delta_min_max(b.as_slice(), valid, &mut lo, &mut hi, &mut count)
                    }
                    NarrowBuffer::U32(b) => {
                        update_delta_min_max(b.as_slice(), valid, &mut lo, &mut hi, &mut count)
                    }
                    NarrowBuffer::U64(b) => {
                        update_delta_min_max(b.as_slice(), valid, &mut lo, &mut hi, &mut count)
                    }
                }
                if count > 0 {
                    self.update_range(base + lo as i128, base + hi as i128, count);
                }
            }
        }
        Ok(())
    }

    fn update_dict(
        &mut self,
        kind: IntKeyKind,
        dict: &DictColumn,
        validity: Option<&Bitmap>,
    ) -> Result<()> {
        let (used_bitmap, valid_row_count) = mark_used_dict_entries(dict, validity);
        if valid_row_count == 0 {
            return Ok(());
        }
        // Compute exact min/max over referenced dictionary entries only, and add the actual
        // build row count (if dict.values itself is nullable, count valid rows accurately).
        let mut dict_bounds = BitmapBounds::default();
        dict_bounds.update_column_with_validity(kind, &dict.values, Some(&used_bitmap))?;
        if dict_bounds.non_null_rows == 0 {
            return Ok(());
        }
        let non_null_rows = if let Column::Nullable(inner) = &dict.values {
            count_dict_non_null_rows(dict, validity, inner.validity())
        } else {
            valid_row_count
        };
        self.update_range(dict_bounds.min, dict_bounds.max, non_null_rows);
        Ok(())
    }
}

#[inline]
fn slice_min_max<T: Copy + Ord>(slice: &[T]) -> Option<(T, T)> {
    let (&first, rest) = slice.split_first()?;
    let (mut lo, mut hi) = (first, first);
    for &v in rest {
        if v < lo {
            lo = v;
        }
        if v > hi {
            hi = v;
        }
    }
    Some((lo, hi))
}

fn update_delta_min_max<D: Copy + Ord + Into<u64>>(
    deltas: &[D],
    valid: &Bitmap,
    lo: &mut u64,
    hi: &mut u64,
    count: &mut usize,
) {
    for (start, len) in SlicesIterator::new(valid) {
        if let Some((d_lo, d_hi)) = slice_min_max(&deltas[start..start + len]) {
            *lo = (*lo).min(d_lo.into());
            *hi = (*hi).max(d_hi.into());
            *count += len;
        }
    }
}

fn mark_used_dict_entries(dict: &DictColumn, validity: Option<&Bitmap>) -> (Bitmap, usize) {
    let dict_len = dict.values.len();
    let mut used = vec![0u8; dict_len.div_ceil(8)];
    let mut row_count = 0usize;
    let mut mark_slice = |start: usize, len: usize| {
        row_count += len;
        match &dict.keys {
            NarrowBuffer::U8(b) => {
                for &k in &b.as_slice()[start..start + len] {
                    let i = k as usize;
                    used[i >> 3] |= 1u8 << (i & 7);
                }
            }
            NarrowBuffer::U16(b) => {
                for &k in &b.as_slice()[start..start + len] {
                    let i = k as usize;
                    used[i >> 3] |= 1u8 << (i & 7);
                }
            }
            NarrowBuffer::U32(b) => {
                for &k in &b.as_slice()[start..start + len] {
                    let i = k as usize;
                    used[i >> 3] |= 1u8 << (i & 7);
                }
            }
            NarrowBuffer::U64(b) => {
                for &k in &b.as_slice()[start..start + len] {
                    let i = k as usize;
                    used[i >> 3] |= 1u8 << (i & 7);
                }
            }
        }
    };
    match validity {
        None => mark_slice(0, dict.len()),
        Some(valid) => {
            for (start, len) in SlicesIterator::new(valid) {
                mark_slice(start, len);
            }
        }
    }
    (
        Bitmap::try_new(used, dict_len).expect("used bitmap matches dict len"),
        row_count,
    )
}

fn count_dict_non_null_rows(
    dict: &DictColumn,
    outer_valid: Option<&Bitmap>,
    val_valid: &Bitmap,
) -> usize {
    let mut count = 0usize;
    let mut count_slice = |start: usize, len: usize| match &dict.keys {
        NarrowBuffer::U8(b) => {
            for &k in &b.as_slice()[start..start + len] {
                count += val_valid.get_bit(k as usize) as usize;
            }
        }
        NarrowBuffer::U16(b) => {
            for &k in &b.as_slice()[start..start + len] {
                count += val_valid.get_bit(k as usize) as usize;
            }
        }
        NarrowBuffer::U32(b) => {
            for &k in &b.as_slice()[start..start + len] {
                count += val_valid.get_bit(k as usize) as usize;
            }
        }
        NarrowBuffer::U64(b) => {
            for &k in &b.as_slice()[start..start + len] {
                count += val_valid.get_bit(k as usize) as usize;
            }
        }
    };
    match outer_valid {
        None => count_slice(0, dict.len()),
        Some(valid) => {
            for (start, len) in SlicesIterator::new(valid) {
                count_slice(start, len);
            }
        }
    }
    count
}

// --- Sequential & atomic bitset population ---

fn set_column_bits_seq(
    kind: IntKeyKind,
    col: &Column,
    validity: Option<&Bitmap>,
    min: i128,
    min_bits: u64,
    far: u64,
    bits: &mut [u64],
) -> Result<()> {
    set_column_bits_with(kind, col, validity, min, min_bits, &mut |off| {
        debug_assert!(off <= far);
        let idx = off as usize;
        bits[idx >> 6] |= 1u64 << (idx & 63);
    })
}

fn set_column_bits_atomic(
    kind: IntKeyKind,
    col: &Column,
    validity: Option<&Bitmap>,
    min: i128,
    min_bits: u64,
    far: u64,
    bits: &[AtomicU64],
) -> Result<()> {
    // Coalesce consecutive keys landing in the same 64-bit word into one atomic OR,
    // avoiding cache-line dirtying when the bit is already set.
    let mut cur_word = 0usize;
    let mut cur_mask = 0u64;
    let flush = |word_idx: usize, mask: u64| {
        if mask != 0 && (mask & !bits[word_idx].load(Ordering::Relaxed)) != 0 {
            bits[word_idx].fetch_or(mask, Ordering::Relaxed);
        }
    };
    set_column_bits_with(kind, col, validity, min, min_bits, &mut |off| {
        debug_assert!(off <= far);
        let wi = (off as usize) >> 6;
        let bit = 1u64 << (off & 63);
        if wi != cur_word {
            flush(cur_word, cur_mask);
            cur_word = wi;
            cur_mask = bit;
        } else {
            cur_mask |= bit;
        }
    })?;
    flush(cur_word, cur_mask);
    Ok(())
}

fn set_column_bits_with(
    kind: IntKeyKind,
    col: &Column,
    validity: Option<&Bitmap>,
    min: i128,
    min_bits: u64,
    set_off: &mut impl FnMut(u64),
) -> Result<()> {
    match col {
        Column::Null { .. } => Ok(()),
        Column::Nullable(nullable) => {
            let col_valid = nullable.validity();
            let null_count = col_valid.null_count();
            if null_count == col_valid.len() {
                return Ok(());
            }
            match (validity, null_count == 0) {
                (None, true) => {
                    set_column_bits_with(kind, nullable.column(), None, min, min_bits, set_off)
                }
                (None, false) => set_column_bits_with(
                    kind,
                    nullable.column(),
                    Some(col_valid),
                    min,
                    min_bits,
                    set_off,
                ),
                (Some(outer), true) => set_column_bits_with(
                    kind,
                    nullable.column(),
                    Some(outer),
                    min,
                    min_bits,
                    set_off,
                ),
                (Some(outer), false) => {
                    let combined = outer & col_valid;
                    if combined.null_count() == combined.len() {
                        return Ok(());
                    }
                    set_column_bits_with(
                        kind,
                        nullable.column(),
                        Some(&combined),
                        min,
                        min_bits,
                        set_off,
                    )
                }
            }
        }
        Column::Encoded(enc) => match enc.as_ref() {
            EncodedColumn::For(for_col) => {
                if IntKeyKind::from_data_type(for_col.data_type()) != Some(kind) {
                    return Err(ErrorCode::Internal(format!(
                        "IntegerBitmapFilter FOR build type mismatch: expected {:?}, got {:?}",
                        kind,
                        for_col.data_type()
                    )));
                }
                // `(base - min) as u64` wraps mod 2^64; since every valid `base + delta - min`
                // lies in `0..=far < 2^30`, `base_shift.wrapping_add(delta)` yields the exact
                // offset even when `base < min` or `delta == u64::MAX`.
                let base_shift = (for_col.base() - min) as u64;
                match for_col.deltas() {
                    NarrowBuffer::U8(b) => {
                        set_for_slice(b.as_slice(), validity, base_shift, |d| d as u64, set_off)
                    }
                    NarrowBuffer::U16(b) => {
                        set_for_slice(b.as_slice(), validity, base_shift, |d| d as u64, set_off)
                    }
                    NarrowBuffer::U32(b) => {
                        set_for_slice(b.as_slice(), validity, base_shift, |d| d as u64, set_off)
                    }
                    NarrowBuffer::U64(b) => {
                        set_for_slice(b.as_slice(), validity, base_shift, |d| d, set_off)
                    }
                }
                Ok(())
            }
            EncodedColumn::Dict(dict_col) => {
                let (used_bitmap, valid_rows) = mark_used_dict_entries(dict_col, validity);
                if valid_rows == 0 {
                    return Ok(());
                }
                set_column_bits_with(
                    kind,
                    &dict_col.values,
                    Some(&used_bitmap),
                    min,
                    min_bits,
                    set_off,
                )
            }
        },
        _ => match (kind, col) {
            (IntKeyKind::Int8, Column::Number(NumberColumn::Int8(buf))) => {
                set_slice_bits(
                    buf.as_slice(),
                    validity,
                    min_bits,
                    |v| v as i64 as u64,
                    set_off,
                );
                Ok(())
            }
            (IntKeyKind::Int16, Column::Number(NumberColumn::Int16(buf))) => {
                set_slice_bits(
                    buf.as_slice(),
                    validity,
                    min_bits,
                    |v| v as i64 as u64,
                    set_off,
                );
                Ok(())
            }
            (IntKeyKind::Int32, Column::Number(NumberColumn::Int32(buf))) => {
                set_slice_bits(
                    buf.as_slice(),
                    validity,
                    min_bits,
                    |v| v as i64 as u64,
                    set_off,
                );
                Ok(())
            }
            (IntKeyKind::Int64, Column::Number(NumberColumn::Int64(buf))) => {
                set_slice_bits(buf.as_slice(), validity, min_bits, |v| v as u64, set_off);
                Ok(())
            }
            (IntKeyKind::UInt8, Column::Number(NumberColumn::UInt8(buf))) => {
                set_slice_bits(buf.as_slice(), validity, min_bits, |v| v as u64, set_off);
                Ok(())
            }
            (IntKeyKind::UInt16, Column::Number(NumberColumn::UInt16(buf))) => {
                set_slice_bits(buf.as_slice(), validity, min_bits, |v| v as u64, set_off);
                Ok(())
            }
            (IntKeyKind::UInt32, Column::Number(NumberColumn::UInt32(buf))) => {
                set_slice_bits(buf.as_slice(), validity, min_bits, |v| v as u64, set_off);
                Ok(())
            }
            (IntKeyKind::UInt64, Column::Number(NumberColumn::UInt64(buf))) => {
                set_slice_bits(buf.as_slice(), validity, min_bits, |v| v, set_off);
                Ok(())
            }
            (IntKeyKind::Date, Column::Date(buf)) => {
                set_slice_bits(
                    buf.as_slice(),
                    validity,
                    min_bits,
                    |v| v as i64 as u64,
                    set_off,
                );
                Ok(())
            }
            (IntKeyKind::Timestamp, Column::Timestamp(buf)) => {
                set_slice_bits(buf.as_slice(), validity, min_bits, |v| v as u64, set_off);
                Ok(())
            }
            (IntKeyKind::TimestampNtz, Column::TimestampNtz(buf)) => {
                set_slice_bits(buf.as_slice(), validity, min_bits, |v| v as u64, set_off);
                Ok(())
            }
            _ => Err(ErrorCode::Internal(format!(
                "IntegerBitmapFilter build type mismatch: expected {:?}, got {:?}",
                kind,
                col.data_type()
            ))),
        },
    }
}

#[inline]
fn set_slice_bits<T: Copy>(
    slice: &[T],
    validity: Option<&Bitmap>,
    min_bits: u64,
    to_u64: impl Fn(T) -> u64 + Copy,
    set_off: &mut impl FnMut(u64),
) {
    match validity {
        None => {
            for &v in slice {
                set_off(to_u64(v).wrapping_sub(min_bits));
            }
        }
        Some(valid) => {
            for (start, len) in SlicesIterator::new(valid) {
                for &v in &slice[start..start + len] {
                    set_off(to_u64(v).wrapping_sub(min_bits));
                }
            }
        }
    }
}

#[inline]
fn set_for_slice<D: Copy>(
    deltas: &[D],
    validity: Option<&Bitmap>,
    base_shift: u64,
    widen: impl Fn(D) -> u64 + Copy,
    set_off: &mut impl FnMut(u64),
) {
    match validity {
        None => {
            for &d in deltas {
                set_off(base_shift.wrapping_add(widen(d)));
            }
        }
        Some(valid) => {
            for (start, len) in SlicesIterator::new(valid) {
                for &d in &deltas[start..start + len] {
                    set_off(base_shift.wrapping_add(widen(d)));
                }
            }
        }
    }
}

// --- 3-tier summary & compact halves construction ---

fn finalize_repr_sync(bits: Vec<u64>) -> BitmapRepr {
    finalize_repr_with_thresholds(bits, SUMMARY_MIN_WORDS, MOST_HALVES)
}

fn finalize_repr_with_thresholds(
    bits: Vec<u64>,
    summary_min_words: usize,
    most_halves: usize,
) -> BitmapRepr {
    let num_words = bits.len();
    if num_words < summary_min_words {
        return BitmapRepr::Direct { bits };
    }
    let num_group_words = num_words.div_ceil(32);
    let (groups, non_empty_groups) = build_groups_range(&bits, 0, num_group_words);

    // > 75% non-empty 32-key groups -> Direct bitset wins.
    if non_empty_groups.saturating_mul(2) > num_words.saturating_mul(3) {
        return BitmapRepr::Direct { bits };
    }
    // <= 50% non-empty 32-key groups AND packed halves fit L3 budget -> Compact tier.
    if non_empty_groups <= num_words && non_empty_groups <= most_halves {
        let ranks = build_ranks(&groups);
        let mut halves = Vec::with_capacity(non_empty_groups);
        for (gw, &gword_orig) in groups.iter().enumerate() {
            let mut left = gword_orig;
            while left != 0 {
                let g = gw * 64 + left.trailing_zeros() as usize;
                halves.push((bits[g >> 1] >> (32 * (g & 1))) as u32);
                left &= left - 1;
            }
        }
        debug_assert_eq!(halves.len(), non_empty_groups);
        return BitmapRepr::Compact {
            groups,
            ranks,
            halves,
        };
    }
    BitmapRepr::Summary { groups, bits }
}

fn build_groups_range(bits: &[u64], gw_start: usize, gw_end: usize) -> (Vec<u64>, usize) {
    let mut out = vec![0u64; gw_end - gw_start];
    let mut non_empty = 0usize;
    for (local_i, gw) in (gw_start..gw_end).enumerate() {
        let base = gw * 32;
        let end = (base + 32).min(bits.len());
        let mut gword = 0u64;
        for (k, &w) in bits[base..end].iter().enumerate() {
            let lo = ((w & 0xffff_ffff) != 0) as u64;
            let hi = ((w >> 32) != 0) as u64;
            gword |= (lo | (hi << 1)) << (2 * k);
        }
        out[local_i] = gword;
        non_empty += gword.count_ones() as usize;
    }
    (out, non_empty)
}

fn build_ranks(groups: &[u64]) -> Vec<u32> {
    let mut ranks = Vec::with_capacity(groups.len());
    let mut prefix = 0u32;
    for &gword in groups {
        ranks.push(prefix);
        prefix += gword.count_ones();
    }
    ranks
}

fn fill_halves_range(
    bits: &[u64],
    groups: &[u64],
    ranks: &[u32],
    gw_start: usize,
    gw_end: usize,
    halves: &[AtomicU32],
) {
    let mut pos = ranks[gw_start] as usize;
    for (gw, &gword) in groups[gw_start..gw_end].iter().enumerate() {
        let gw = gw_start + gw;
        let mut left = gword;
        while left != 0 {
            let g = gw * 64 + left.trailing_zeros() as usize;
            let half = (bits[g >> 1] >> (32 * (g & 1))) as u32;
            halves[pos].store(half, Ordering::Relaxed);
            pos += 1;
            left &= left - 1;
        }
    }
    debug_assert_eq!(
        pos,
        if gw_end < groups.len() {
            ranks[gw_end] as usize
        } else {
            halves.len()
        }
    );
}

fn partition_columns(columns: &[Column], workers: usize) -> Vec<(usize, usize)> {
    if columns.is_empty() {
        return Vec::new();
    }
    let workers = workers.min(columns.len()).max(1);
    let total_rows: usize = columns.iter().map(Column::len).sum();
    let target = (total_rows / workers).max(1);
    let mut ranges = Vec::with_capacity(workers);
    let mut start = 0usize;
    let mut acc = 0usize;
    for (i, col) in columns.iter().enumerate() {
        acc += col.len();
        let remaining_cols = columns.len() - (i + 1);
        let remaining_buckets = workers - ranges.len() - 1;
        if remaining_buckets > 0 && (acc >= target || remaining_cols == remaining_buckets) {
            ranges.push((start, i + 1));
            start = i + 1;
            acc = 0;
        }
    }
    if start < columns.len() {
        ranges.push((start, columns.len()));
    }
    ranges
}

fn alloc_zeroed_atomic_u64(len: usize) -> Vec<AtomicU64> {
    const {
        assert!(size_of::<AtomicU64>() == size_of::<u64>());
        assert!(align_of::<AtomicU64>() == align_of::<u64>());
    }
    let vec = vec![0u64; len];
    let (ptr, len, cap) = vec.into_raw_parts();
    // SAFETY: `AtomicU64` has identical size, alignment, and all-zero bit validity as `u64`.
    unsafe { Vec::from_raw_parts(ptr.cast::<AtomicU64>(), len, cap) }
}

fn into_u64_vec(vec: Vec<AtomicU64>) -> Vec<u64> {
    const {
        assert!(size_of::<AtomicU64>() == size_of::<u64>());
        assert!(align_of::<AtomicU64>() == align_of::<u64>());
    }
    let (ptr, len, cap) = vec.into_raw_parts();
    // SAFETY: Unique ownership of `vec`; `AtomicU64` and `u64` share identical layout.
    unsafe { Vec::from_raw_parts(ptr.cast::<u64>(), len, cap) }
}

fn alloc_zeroed_atomic_u32(len: usize) -> Vec<AtomicU32> {
    const {
        assert!(size_of::<AtomicU32>() == size_of::<u32>());
        assert!(align_of::<AtomicU32>() == align_of::<u32>());
    }
    let vec = vec![0u32; len];
    let (ptr, len, cap) = vec.into_raw_parts();
    // SAFETY: `AtomicU32` has identical size, alignment, and all-zero bit validity as `u32`.
    unsafe { Vec::from_raw_parts(ptr.cast::<AtomicU32>(), len, cap) }
}

fn into_u32_vec(vec: Vec<AtomicU32>) -> Vec<u32> {
    const {
        assert!(size_of::<AtomicU32>() == size_of::<u32>());
        assert!(align_of::<AtomicU32>() == align_of::<u32>());
    }
    let (ptr, len, cap) = vec.into_raw_parts();
    // SAFETY: Unique ownership of `vec`; `AtomicU32` and `u32` share identical layout.
    unsafe { Vec::from_raw_parts(ptr.cast::<u32>(), len, cap) }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use databend_common_column::buffer::Buffer;
    use databend_common_expression::FromData;
    use databend_common_expression::types::DateType;
    use databend_common_expression::types::Int8Type;
    use databend_common_expression::types::Int16Type;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::TimestampNtzType;
    use databend_common_expression::types::TimestampType;
    use databend_common_expression::types::UInt8Type;
    use databend_common_expression::types::UInt16Type;
    use databend_common_expression::types::UInt32Type;
    use databend_common_expression::types::UInt64Type;
    use databend_common_expression::types::nullable::NullableColumn;

    use super::*;

    /// Simple deterministic SplitMix64 PRNG for reproducible tests without external crates.
    struct Rng(u64);
    impl Rng {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }
    }

    fn eval_bits(filter: &IntegerBitmapFilter, col: &Column) -> Vec<bool> {
        filter
            .filter_columns(std::slice::from_ref(col), col.len())
            .unwrap()
            .iter()
            .collect()
    }

    fn nullable(col: Column, valid: &[bool]) -> Column {
        Column::Nullable(Box::new(NullableColumn::new(
            col,
            Bitmap::from_iter(valid.iter().copied()),
        )))
    }

    fn build_with_forced_thresholds(
        kind: IntKeyKind,
        columns: &[Column],
        summary_min_words: usize,
        most_halves: usize,
    ) -> IntegerBitmapFilter {
        let mut bounds = BitmapBounds::default();
        for col in columns {
            bounds.update_column(kind, col).unwrap();
        }
        let min = bounds.min;
        let max = bounds.max;
        let min_bits = min as u64;
        let far = (max - min) as u64;
        let mut bits = vec![0u64; (far as usize / 64) + 1];
        for col in columns {
            set_column_bits_seq(kind, col, None, min, min_bits, far, &mut bits).unwrap();
        }
        let repr = finalize_repr_with_thresholds(bits, summary_min_words, most_halves);
        IntegerBitmapFilter {
            kind,
            min,
            max,
            min_bits,
            far,
            repr,
        }
    }

    #[test]
    fn test_eligibility_and_overflow_safe_span() {
        assert!(!is_span_eligible(0, 0, 0));
        assert!(!is_span_eligible(10, 5, 10));
        assert!(is_span_eligible(0, 0, 1));
        assert!(is_span_eligible(i64::MIN as i128, i64::MIN as i128, 1));
        assert!(is_span_eligible(i64::MAX as i128, i64::MAX as i128, 1));
        assert!(is_span_eligible(u64::MAX as i128, u64::MAX as i128, 1));

        // Full signed / unsigned 64-bit spans must never overflow and must be rejected.
        assert!(!is_span_eligible(
            i64::MIN as i128,
            i64::MAX as i128,
            1_000_000
        ));
        assert!(!is_span_eligible(0, u64::MAX as i128, 1_000_000));
        assert!(!is_span_eligible(0, MAX_BITMAP_SPAN as i128, 100_000_000));
        assert!(is_span_eligible(
            0,
            (MAX_BITMAP_SPAN - 1) as i128,
            10_000_000
        ));

        // SF100 TPC-H Q4 (5.7M), Q5 (4.5M), Q21 (3M), Q12 (3.1M) across 600M l_orderkey span.
        assert!(is_span_eligible(1, 600_000_000, 5_700_000));
        assert!(is_span_eligible(1, 600_000_000, 4_500_000));
        assert!(is_span_eligible(1, 600_000_000, 3_000_000));
        assert!(is_span_eligible(1, 600_000_000, 3_100_000));
        // Q8 part (133k across 20M span).
        assert!(is_span_eligible(1, 20_000_000, 133_000));
        // Tiny build count over huge span must be rejected.
        assert!(!is_span_eligible(1, 600_000_000, 10));

        // Supported vs unsupported data types.
        for ty in [
            DataType::Number(NumberDataType::Int8),
            DataType::Number(NumberDataType::Int16),
            DataType::Number(NumberDataType::Int32),
            DataType::Number(NumberDataType::Int64),
            DataType::Number(NumberDataType::UInt8),
            DataType::Number(NumberDataType::UInt16),
            DataType::Number(NumberDataType::UInt32),
            DataType::Number(NumberDataType::UInt64),
            DataType::Date,
            DataType::Timestamp,
            DataType::TimestampNtz,
            DataType::Number(NumberDataType::Int64).wrap_nullable(),
        ] {
            assert!(IntKeyKind::from_data_type(&ty).is_some(), "expected {ty:?}");
        }
        for ty in [
            DataType::Number(NumberDataType::Float32),
            DataType::Number(NumberDataType::Float64),
            DataType::String,
            DataType::Boolean,
            DataType::Binary,
        ] {
            assert!(
                IntKeyKind::from_data_type(&ty).is_none(),
                "unexpected {ty:?}"
            );
        }
    }

    #[test]
    fn test_all_three_tiers_real_production_scale_and_parity() {
        // Real >= 4 MiB raw bitmap (`SUMMARY_MIN_WORDS = 524_288` words = 33,554,432 bits).
        // Non-multiple of 32 words to exercise partial trailing group words.
        let span_max: i64 = (SUMMARY_MIN_WORDS as i64) * 64 + 100;

        // --- Tier 1 (Direct, < 4 MiB) ---
        let small_keys: Vec<i64> = (0..10_000).map(|i| i * 37 - 50_000).collect();
        let small_set: HashSet<i64> = small_keys.iter().copied().collect();
        let f_direct = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[
            Int64Type::from_data(small_keys),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(f_direct.tier(), BitmapTier::Direct);
        let probe_vals: Vec<i64> = (-50_050..320_050).step_by(19).collect();
        let expected: Vec<bool> = probe_vals.iter().map(|v| small_set.contains(v)).collect();
        assert_eq!(
            eval_bits(&f_direct, &Int64Type::from_data(probe_vals)),
            expected
        );

        // --- Tier 3 (Compact: >= 4 MiB, <= 50% groups non-empty, <= 24 MiB halves) ---
        // Populate ~16.7% of 32-key groups (step 192 -> 1 key per 6 groups) plus exact endpoints.
        let mut compact_keys: Vec<i64> = (0..=span_max).step_by(192).collect();
        compact_keys.push(span_max);
        let compact_set: HashSet<i64> = compact_keys.iter().copied().collect();
        let f_compact = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[
            Int64Type::from_data(compact_keys),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(f_compact.tier(), BitmapTier::Compact);
        // Raw 4 MiB bits must be dropped; groups (~128 KiB) + ranks (~64 KiB) + halves (~683 KiB) < 1 MiB.
        assert!(f_compact.memory_bytes() < 1_024 * 1024);

        let mut rng = Rng(0x1234_5678_9abc_def0);
        let mut probes = vec![
            -100,
            -1,
            0,
            1,
            31,
            32,
            191,
            192,
            193,
            span_max - 1,
            span_max,
            span_max + 1,
            i64::MIN,
            i64::MAX,
        ];
        for _ in 0..4096 {
            let v = (rng.next_u64() % (span_max as u64 + 1000)) as i64 - 500;
            probes.push(v);
        }
        let expected: Vec<bool> = probes.iter().map(|v| compact_set.contains(v)).collect();
        assert_eq!(
            eval_bits(&f_compact, &Int64Type::from_data(probes.clone())),
            expected
        );

        // --- Tier 2 (Summary: >= 4 MiB, 50% < non-empty groups <= 75%) ---
        // Populate 2 out of every 3 groups (66.7% occupancy -> Summary tier).
        let mut summary_keys = Vec::with_capacity(750_000);
        let total_groups = (span_max as usize / 32) + 1;
        for g in 0..total_groups {
            if g % 3 != 2 {
                let v = (g as i64) * 32 + ((g % 32) as i64);
                if v <= span_max {
                    summary_keys.push(v);
                }
            }
        }
        summary_keys.push(0);
        summary_keys.push(span_max);
        let summary_set: HashSet<i64> = summary_keys.iter().copied().collect();
        let f_summary = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[
            Int64Type::from_data(summary_keys),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(f_summary.tier(), BitmapTier::Summary);
        let expected: Vec<bool> = probes.iter().map(|v| summary_set.contains(v)).collect();
        assert_eq!(
            eval_bits(&f_summary, &Int64Type::from_data(probes.clone())),
            expected
        );

        // --- Tier 1 fallback when >= 4 MiB and > 75% groups non-empty ---
        // Populate 4 out of every 5 groups (80% occupancy -> Direct tier, drops groups).
        let mut dense_keys = Vec::with_capacity(900_000);
        for g in 0..total_groups {
            if g % 5 != 4 {
                let v = (g as i64) * 32 + ((g % 31) as i64);
                if v <= span_max {
                    dense_keys.push(v);
                }
            }
        }
        dense_keys.push(0);
        dense_keys.push(span_max);
        let dense_set: HashSet<i64> = dense_keys.iter().copied().collect();
        let f_dense = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[
            Int64Type::from_data(dense_keys),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(f_dense.tier(), BitmapTier::Direct);
        let expected: Vec<bool> = probes.iter().map(|v| dense_set.contains(v)).collect();
        assert_eq!(eval_bits(&f_dense, &Int64Type::from_data(probes)), expected);
    }

    #[test]
    fn test_most_halves_cap_selects_summary_tier() {
        // <= 50% groups non-empty, but halves count exceeds `most_halves` -> must fall back to Summary.
        let build_col = Int64Type::from_data((0..2000).map(|i| i * 96).collect::<Vec<_>>());
        let f = build_with_forced_thresholds(IntKeyKind::Int64, &[build_col], 16, 100);
        assert_eq!(f.tier(), BitmapTier::Summary);
        let probe: Vec<i64> = (0..1000).map(|i| i * 48).collect();
        let expected: Vec<bool> = probe.iter().map(|v| *v % 96 == 0).collect();
        assert_eq!(eval_bits(&f, &Int64Type::from_data(probe)), expected);
    }

    #[test]
    fn test_signed_unsigned_boundaries_and_negative_keys() {
        // 1. i64::MIN boundary
        let min_keys = vec![
            i64::MIN,
            i64::MIN + 1,
            i64::MIN + 63,
            i64::MIN + 64,
            i64::MIN + 1000,
        ];
        let f_min = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[
            Int64Type::from_data(min_keys.clone()),
        ])
        .unwrap()
        .unwrap();
        let probes = vec![
            i64::MIN,
            i64::MIN + 1,
            i64::MIN + 2,
            i64::MIN + 63,
            i64::MIN + 64,
            i64::MIN + 1000,
            i64::MIN + 1001,
            -1,
            0,
            1,
            i64::MAX - 1,
            i64::MAX,
        ];
        let set: HashSet<i64> = min_keys.into_iter().collect();
        assert_eq!(
            eval_bits(&f_min, &Int64Type::from_data(probes.clone())),
            probes.iter().map(|v| set.contains(v)).collect::<Vec<_>>()
        );

        // 2. i64::MAX boundary
        let max_keys = vec![i64::MAX - 500, i64::MAX - 64, i64::MAX - 1, i64::MAX];
        let f_max = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[
            Int64Type::from_data(max_keys.clone()),
        ])
        .unwrap()
        .unwrap();
        let probes = vec![
            i64::MIN,
            i64::MIN + 1,
            -1,
            0,
            i64::MAX - 501,
            i64::MAX - 500,
            i64::MAX - 64,
            i64::MAX - 2,
            i64::MAX - 1,
            i64::MAX,
        ];
        let set: HashSet<i64> = max_keys.into_iter().collect();
        assert_eq!(
            eval_bits(&f_max, &Int64Type::from_data(probes.clone())),
            probes.iter().map(|v| set.contains(v)).collect::<Vec<_>>()
        );

        // 3. Signed range crossing zero
        let cross_keys = vec![-1000i64, -64, -1, 0, 1, 64, 1000];
        let f_cross = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[
            Int64Type::from_data(cross_keys.clone()),
        ])
        .unwrap()
        .unwrap();
        let probes = vec![
            i64::MIN,
            -1001,
            -1000,
            -65,
            -64,
            -2,
            -1,
            0,
            1,
            2,
            64,
            1000,
            1001,
            i64::MAX,
        ];
        let set: HashSet<i64> = cross_keys.into_iter().collect();
        assert_eq!(
            eval_bits(&f_cross, &Int64Type::from_data(probes.clone())),
            probes.iter().map(|v| set.contains(v)).collect::<Vec<_>>()
        );

        // 4. u64 high range near u64::MAX
        let u64_keys = vec![u64::MAX - 1000, u64::MAX - 64, u64::MAX - 1, u64::MAX];
        let f_u64 = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::UInt64, &[
            UInt64Type::from_data(u64_keys.clone()),
        ])
        .unwrap()
        .unwrap();
        let probes = vec![
            0u64,
            1,
            100,
            (i64::MAX as u64),
            (i64::MAX as u64) + 1,
            u64::MAX - 1001,
            u64::MAX - 1000,
            u64::MAX - 64,
            u64::MAX - 2,
            u64::MAX - 1,
            u64::MAX,
        ];
        let set: HashSet<u64> = u64_keys.into_iter().collect();
        assert_eq!(
            eval_bits(&f_u64, &UInt64Type::from_data(probes.clone())),
            probes.iter().map(|v| set.contains(v)).collect::<Vec<_>>()
        );

        // 5. u64 full-range rejection (span == 2^64)
        let wide_u64 = UInt64Type::from_data(vec![0u64, u64::MAX]);
        assert!(
            IntegerBitmapFilter::try_build_from_columns(IntKeyKind::UInt64, &[wide_u64])
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_all_integer_date_timestamp_types() {
        // Int8 (full range -128..=127)
        let f =
            IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int8, &[Int8Type::from_data(
                vec![i8::MIN, -1, 0, 42, i8::MAX],
            )])
            .unwrap()
            .unwrap();
        assert_eq!(
            eval_bits(
                &f,
                &Int8Type::from_data(vec![i8::MIN, -2, -1, 0, 1, 42, i8::MAX])
            ),
            vec![true, false, true, true, false, true, true]
        );

        // Int16
        let f = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int16, &[
            Int16Type::from_data(vec![i16::MIN, -300, 0, 300, i16::MAX]),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            eval_bits(
                &f,
                &Int16Type::from_data(vec![i16::MIN, -301, -300, 0, 300, i16::MAX])
            ),
            vec![true, false, true, true, true, true]
        );

        // Int32
        let f = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int32, &[
            Int32Type::from_data(vec![-50_000, -1, 0, 100_000]),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            eval_bits(
                &f,
                &Int32Type::from_data(vec![i32::MIN, -50_000, -2, -1, 0, 100_000, i32::MAX])
            ),
            vec![false, true, false, true, true, true, false]
        );

        // UInt8, UInt16, UInt32
        let f = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::UInt8, &[
            UInt8Type::from_data(vec![0u8, 128, 255]),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            eval_bits(&f, &UInt8Type::from_data(vec![0u8, 1, 128, 254, 255])),
            vec![true, false, true, false, true]
        );

        let f = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::UInt16, &[
            UInt16Type::from_data(vec![0u16, 1000, u16::MAX]),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            eval_bits(&f, &UInt16Type::from_data(vec![0u16, 999, 1000, u16::MAX])),
            vec![true, false, true, true]
        );

        let f = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::UInt32, &[
            UInt32Type::from_data(vec![u32::MAX - 100, u32::MAX]),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            eval_bits(
                &f,
                &UInt32Type::from_data(vec![0u32, u32::MAX - 101, u32::MAX - 100, u32::MAX])
            ),
            vec![false, false, true, true]
        );

        // Date (i32)
        let f =
            IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Date, &[DateType::from_data(
                vec![-100i32, 0, 19_000],
            )])
            .unwrap()
            .unwrap();
        assert_eq!(
            eval_bits(
                &f,
                &DateType::from_data(vec![-101i32, -100, 0, 1, 19_000, 19_001])
            ),
            vec![false, true, true, false, true, false]
        );

        // Timestamp & TimestampNtz (i64)
        let ts_base = 1_700_000_000_000_000i64;
        let f = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Timestamp, &[
            TimestampType::from_data(vec![ts_base, ts_base + 500, ts_base + 10_000]),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            eval_bits(
                &f,
                &TimestampType::from_data(vec![
                    ts_base - 1,
                    ts_base,
                    ts_base + 500,
                    ts_base + 10_001
                ])
            ),
            vec![false, true, true, false]
        );

        let f = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::TimestampNtz, &[
            TimestampNtzType::from_data(vec![ts_base, ts_base + 77]),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(
            eval_bits(
                &f,
                &TimestampNtzType::from_data(vec![ts_base, ts_base + 76, ts_base + 77])
            ),
            vec![true, false, true]
        );
    }

    #[test]
    fn test_empty_single_value_nullable_and_word_tail_lengths() {
        // Empty build (no rows -> None).
        assert!(
            IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[])
                .unwrap()
                .is_none()
        );
        // All-NULL build -> Empty tier matching nothing.
        let all_null_build = nullable(Int64Type::from_data(vec![10, 20, 30]), &[
            false, false, false,
        ]);
        let f_empty =
            IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[all_null_build])
                .unwrap()
                .unwrap();
        assert_eq!(f_empty.tier(), BitmapTier::Empty);
        assert_eq!(
            eval_bits(&f_empty, &Int64Type::from_data(vec![10, 20, 30])),
            vec![false, false, false]
        );

        // Single-value build (min == max, far == 0).
        let f_single = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[
            Int64Type::from_data(vec![-777, -777, -777]),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(f_single.tier(), BitmapTier::Direct);
        assert_eq!(
            eval_bits(
                &f_single,
                &Int64Type::from_data(vec![-778, -777, -776, 0, i64::MIN, i64::MAX])
            ),
            vec![false, true, false, false, false, false]
        );

        // Nullable build must ignore NULL backing values (backing 0 must not pull min down or match).
        let nb = nullable(Int64Type::from_data(vec![0, 100, 999_999_999_999, 105]), &[
            false, true, false, true,
        ]);
        let f_nb = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[nb])
            .unwrap()
            .unwrap();
        assert_eq!(
            eval_bits(
                &f_nb,
                &Int64Type::from_data(vec![0, 100, 105, 999_999_999_999])
            ),
            vec![false, true, true, false]
        );

        // Nullable probe columns (all-null, zero-null, mixed-null, Column::Null).
        assert_eq!(eval_bits(&f_nb, &Column::Null { len: 4 }), vec![
            false, false, false, false
        ]);
        let p_all_null = nullable(Int64Type::from_data(vec![100, 105]), &[false, false]);
        assert_eq!(eval_bits(&f_nb, &p_all_null), vec![false, false]);
        let p_no_null = nullable(Int64Type::from_data(vec![100, 101, 105]), &[
            true, true, true,
        ]);
        assert_eq!(eval_bits(&f_nb, &p_no_null), vec![true, false, true]);
        let p_mixed = nullable(Int64Type::from_data(vec![100, 100, 105, 105]), &[
            true, false, false, true,
        ]);
        assert_eq!(eval_bits(&f_nb, &p_mixed), vec![true, false, false, true]);

        // Word-packing tail lengths across 0..=129.
        let build_vals: Vec<i64> = (0..200).filter(|x| x % 3 == 0).collect();
        let set: HashSet<i64> = build_vals.iter().copied().collect();
        let f = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[
            Int64Type::from_data(build_vals),
        ])
        .unwrap()
        .unwrap();
        for n in [0usize, 1, 2, 7, 8, 9, 31, 32, 33, 63, 64, 65, 127, 128, 129] {
            let p: Vec<i64> = (0..n as i64).collect();
            let expected: Vec<bool> = p.iter().map(|v| set.contains(v)).collect();
            assert_eq!(eval_bits(&f, &Int64Type::from_data(p)), expected, "len={n}");
        }

        // Error handling on arity / length / type mismatch.
        let c = Int64Type::from_data(vec![1, 2]);
        assert!(f.filter_columns(&[c.clone(), c.clone()], 2).is_err());
        assert!(f.filter_columns(&[c], 3).is_err());
        assert!(
            f.filter_columns(&[Int32Type::from_data(vec![1, 2])], 2)
                .is_err()
        );
    }

    #[test]
    fn test_encoded_for_and_dict_columns_across_all_tiers() {
        // Build keys spanning [10_000, 120_000] so we can instantiate Direct, Summary, and Compact.
        let mut build_keys = Vec::new();
        for g in 0..3400 {
            if g % 4 == 0 {
                build_keys.push(10_000i64 + g * 32 + (g % 17));
            }
        }
        build_keys.push(120_000);
        let build_set: HashSet<i64> = build_keys.iter().copied().collect();
        let build_col = Int64Type::from_data(build_keys);

        let f_direct = build_with_forced_thresholds(
            IntKeyKind::Int64,
            &[build_col.clone()],
            100_000,
            MOST_HALVES,
        );
        let f_summary =
            build_with_forced_thresholds(IntKeyKind::Int64, &[build_col.clone()], 16, 10);
        let f_compact =
            build_with_forced_thresholds(IntKeyKind::Int64, &[build_col], 16, MOST_HALVES);
        assert_eq!(f_direct.tier(), BitmapTier::Direct);
        assert_eq!(f_summary.tier(), BitmapTier::Summary);
        assert_eq!(f_compact.tier(), BitmapTier::Compact);

        let filters = [&f_direct, &f_summary, &f_compact];

        // 1. FOR columns: disjoint below, disjoint above, partial below, partial above, fully inside.
        let for_cases: Vec<Vec<i64>> = vec![
            (0..150).map(|i| i * 50).collect(),
            (0..150).map(|i| 200_000 + i * 50).collect(),
            (0..300).map(|i| 8_000 + i * 32).collect(),
            (0..300).map(|i| 115_000 + i * 32).collect(),
            (0..300).map(|i| 10_000 + i * 128 + (i % 17)).collect(),
        ];
        for vals in &for_cases {
            let plain = Int64Type::from_data(vals.clone());
            let for_col = Column::Encoded(Box::new(EncodedColumn::For(
                ForColumn::try_encode(&plain).unwrap(),
            )));
            let expected: Vec<bool> = vals.iter().map(|v| build_set.contains(v)).collect();
            for f in filters {
                assert_eq!(eval_bits(f, &for_col), expected);
            }
            // Also nullable FOR column.
            let valid: Vec<bool> = (0..vals.len()).map(|i| i % 3 != 0).collect();
            let null_for = nullable(for_col, &valid);
            let expected_null: Vec<bool> =
                expected.iter().zip(&valid).map(|(&h, &v)| h && v).collect();
            for f in filters {
                assert_eq!(eval_bits(f, &null_for), expected_null);
            }
        }

        // 2. FOR column with extreme base and u64::MAX delta on UInt64.
        let u64_f = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::UInt64, &[
            UInt64Type::from_data(vec![u64::MAX - 10, u64::MAX - 5, u64::MAX]),
        ])
        .unwrap()
        .unwrap();
        let u64_for = Column::Encoded(Box::new(EncodedColumn::For(ForColumn::new(
            DataType::Number(NumberDataType::UInt64),
            0,
            u64::MAX,
            NarrowBuffer::U64(Buffer::from(vec![
                0u64,
                u64::MAX - 11,
                u64::MAX - 10,
                u64::MAX - 5,
                u64::MAX,
            ])),
        ))));
        assert_eq!(eval_bits(&u64_f, &u64_for), vec![
            false, false, true, true, true
        ]);

        // 3. Dictionary columns: mixed, all-miss, all-hit.
        let dict_vals = vec![9_999i64, 10_000, 10_001, 10_128, 120_000, 120_001];
        let dict_col = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
            NarrowBuffer::pack(
                (0..200usize).map(|i| (i % dict_vals.len()) as u64),
                dict_vals.len() as u64 - 1,
            ),
            Int64Type::from_data(dict_vals.clone()),
        ))));
        let expected_dict: Vec<bool> = (0..200)
            .map(|i| build_set.contains(&dict_vals[i % dict_vals.len()]))
            .collect();
        for f in filters {
            assert_eq!(eval_bits(f, &dict_col), expected_dict);
        }

        // All-miss and all-hit Dict fast paths.
        let all_miss_dict = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
            NarrowBuffer::pack((0..100usize).map(|i| (i % 2) as u64), 1),
            Int64Type::from_data(vec![1i64, 2]),
        ))));
        let all_hit_dict = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
            NarrowBuffer::pack((0..100usize).map(|i| (i % 2) as u64), 1),
            Int64Type::from_data(vec![10_000i64, 120_000]),
        ))));
        for f in filters {
            assert_eq!(eval_bits(f, &all_miss_dict), vec![false; 100]);
            assert_eq!(eval_bits(f, &all_hit_dict), vec![true; 100]);
        }

        // 4. Encoded BUILD columns (FOR build & filtered Dict build with unused entries).
        let unused_entry_dict = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
            NarrowBuffer::pack([0u64, 2, 0].into_iter(), 2),
            // Entry 1 (999_999_999_999) is UNUSED and must NOT enter the bitmap or blow up span!
            Int64Type::from_data(vec![50i64, 999_999_999_999, 60]),
        ))));
        let f_dict_build =
            IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[unused_entry_dict])
                .unwrap()
                .unwrap();
        assert_eq!(
            eval_bits(
                &f_dict_build,
                &Int64Type::from_data(vec![50, 55, 60, 999_999_999_999])
            ),
            vec![true, false, true, false]
        );

        let for_build = Column::Encoded(Box::new(EncodedColumn::For(
            ForColumn::try_encode(&Int64Type::from_data(vec![1000i64, 1005, 1020])).unwrap(),
        )));
        let f_for_build =
            IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &[for_build])
                .unwrap()
                .unwrap();
        assert_eq!(
            eval_bits(
                &f_for_build,
                &Int64Type::from_data(vec![999, 1000, 1005, 1010, 1020, 1021])
            ),
            vec![false, true, true, false, true, false]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_random_and_clustered_parity_including_parallel_async_build() {
        let mut rng = Rng(0xdead_beef_cafe_babe);

        // Random + clustered build keys across 16 chunks (total > PARALLEL_MIN_ROWS to exercise
        // the parallel async builder on all chunks).
        let mut all_build = Vec::with_capacity(80_000);
        let mut chunks = Vec::new();
        for c in 0..16 {
            let mut chunk = Vec::with_capacity(5_000);
            for i in 0..5_000 {
                // Mix clustered TPC-H-like orderkeys (8 keys per 32-key group) and random keys.
                let v = if c % 2 == 0 {
                    let group = (rng.next_u64() % 200_000) as i64;
                    group * 32 + (i % 8) as i64 - 1_000_000
                } else {
                    (rng.next_u64() % 6_400_000) as i64 - 1_000_000
                };
                chunk.push(v);
                all_build.push(v);
            }
            chunks.push(Int64Type::from_data(chunk));
        }

        let reference: HashSet<i64> = all_build.iter().copied().collect();
        let min = *all_build.iter().min().unwrap() as i128;
        let max = *all_build.iter().max().unwrap() as i128;

        let f_async = IntegerBitmapFilter::build_async(
            IntKeyKind::Int64,
            min,
            max,
            all_build.len(),
            chunks.clone(),
            4,
        )
        .await
        .unwrap();
        let f_sync = IntegerBitmapFilter::try_build_from_columns(IntKeyKind::Int64, &chunks)
            .unwrap()
            .unwrap();
        let f_summary = build_with_forced_thresholds(IntKeyKind::Int64, &chunks, 16, 10);
        let f_compact = build_with_forced_thresholds(IntKeyKind::Int64, &chunks, 16, MOST_HALVES);

        let mut probe = Vec::with_capacity(20_000);
        for _ in 0..15_000 {
            probe.push((rng.next_u64() % 7_000_000) as i64 - 1_300_000);
        }
        // Also inject known hits + extreme outliers.
        for &k in all_build.iter().step_by(17) {
            probe.push(k);
        }
        probe.extend([
            i64::MIN,
            min as i64 - 1,
            min as i64,
            max as i64,
            max as i64 + 1,
            i64::MAX,
        ]);

        let expected: Vec<bool> = probe.iter().map(|v| reference.contains(v)).collect();
        let probe_col = Int64Type::from_data(probe);

        assert_eq!(eval_bits(&f_async, &probe_col), expected);
        assert_eq!(eval_bits(&f_sync, &probe_col), expected);
        assert_eq!(eval_bits(&f_summary, &probe_col), expected);
        assert_eq!(eval_bits(&f_compact, &probe_col), expected);

        // Also exercise parallel async Compact build at real >= 4 MiB scale.
        let big_max = (SUMMARY_MIN_WORDS as i64) * 64 + 320;
        let big_chunks: Vec<Column> = (0..8)
            .map(|w| {
                let start = w * (big_max / 8);
                let end = if w == 7 {
                    big_max
                } else {
                    (w + 1) * (big_max / 8)
                };
                let mut vals: Vec<i64> = (start..=end).step_by(192).collect();
                if w == 0 {
                    vals.push(0);
                }
                if w == 7 {
                    vals.push(big_max);
                }
                Int64Type::from_data(vals)
            })
            .collect();
        let mut big_set = HashSet::new();
        let mut big_rows = 0usize;
        for c in &big_chunks {
            if let Column::Number(NumberColumn::Int64(buf)) = c {
                big_rows += buf.len();
                big_set.extend(buf.iter().copied());
            }
        }
        let f_big_async = IntegerBitmapFilter::build_async(
            IntKeyKind::Int64,
            0,
            big_max as i128,
            big_rows,
            big_chunks,
            4,
        )
        .await
        .unwrap();
        assert_eq!(f_big_async.tier(), BitmapTier::Compact);
        let big_probes: Vec<i64> = (0..5000)
            .map(|_| (rng.next_u64() % (big_max as u64 + 200)) as i64 - 100)
            .chain([0, 192, big_max - 1, big_max, big_max + 1])
            .collect();
        let big_expected: Vec<bool> = big_probes.iter().map(|v| big_set.contains(v)).collect();
        assert_eq!(
            eval_bits(&f_big_async, &Int64Type::from_data(big_probes)),
            big_expected
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_bitmap_build_collector_multi_worker_and_abort_paths() {
        // 1. Multi-worker merge across positive, negative, nullable, and empty chunks.
        let shared = Arc::new(BitmapBuildCollector::new_for_test(0, IntKeyKind::Int64));
        let mut w1 = LocalBitmapCollector::new(shared.clone());
        let mut w2 = LocalBitmapCollector::new(shared.clone());
        let w3 = LocalBitmapCollector::new(shared.clone());

        w1.add_column(&Int64Type::from_data(vec![-50, -10, 0]))
            .unwrap();
        w2.add_column(&nullable(
            Int64Type::from_data(vec![999_999_999, 10, 50]),
            &[false, true, true],
        ))
        .unwrap();
        w1.finish(false);
        w2.finish(false);
        w3.finish(false); // 0-row worker

        assert!(shared.can_build_bitmap(6));
        assert!(!shared.can_build_bitmap(5)); // row-count mismatch safety guard
        let filter = shared.build_async(2).await.unwrap();
        // `can_build_bitmap` remains stable even after `build_async` drains `columns`.
        assert!(shared.can_build_bitmap(6));
        assert_eq!(
            eval_bits(
                &filter,
                &Int64Type::from_data(vec![-50, -10, 0, 10, 50, 999_999_999, 1])
            ),
            vec![true, true, true, true, true, false, false]
        );

        // 2. All-NULL build through collector produces Empty tier.
        let shared_null = Arc::new(BitmapBuildCollector::new_for_test(0, IntKeyKind::Int32));
        let mut wn = LocalBitmapCollector::new(shared_null.clone());
        wn.add_column(&Column::Null { len: 4 }).unwrap();
        wn.finish(false);
        assert!(shared_null.can_build_bitmap(4));
        let empty_f = shared_null.build_async(1).await.unwrap();
        assert_eq!(empty_f.tier(), BitmapTier::Empty);
        assert_eq!(
            eval_bits(&empty_f, &Int32Type::from_data(vec![0, 1, -1])),
            vec![false, false, false]
        );

        // 3. Disabled local builder aborts shared collector.
        let shared_disabled = Arc::new(BitmapBuildCollector::new_for_test(0, IntKeyKind::Int64));
        let mut wd = LocalBitmapCollector::new(shared_disabled.clone());
        wd.add_column(&Int64Type::from_data(vec![1, 2, 3])).unwrap();
        wd.finish(true);
        assert!(shared_disabled.is_aborted());
        assert!(!shared_disabled.can_build_bitmap(3));

        // 4. Dropped hybrid_state Weak handle treats join as spilled and rejects bitmap build.
        let shared_spilled = Arc::new(BitmapBuildCollector::new(0, IntKeyKind::Int64, Weak::new()));
        let mut ws = LocalBitmapCollector::new(shared_spilled.clone());
        ws.add_column(&Int64Type::from_data(vec![1, 2, 3])).unwrap();
        ws.finish(false);
        assert!(shared_spilled.is_aborted());
        assert!(!shared_spilled.can_build_bitmap(3));
    }
}
