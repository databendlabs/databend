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

//! Streaming O(1)-amortized sliding window MIN/MAX engine using a 64-bit bitmask
//! monotonic stack combined with a chunk-64 monotonic deque.
//!
//! For every pushed position `r`, a `u64` mask stores the monotonic stack of the
//! active window ending at `r` over at most the last 64 elements (bit `k` represents
//! position `r - k`, and NULL rows leave bit 0 unset). Any sub-64 range `[l, r]` is
//! answered in O(1) via a single left-shift and `leading_zeros`. Ranges of length
//! `64..128` combine two 64-element boundary queries; ranges `>= 128` combine the
//! two 64-element boundary queries with the front of a monotonic deque over complete
//! aligned 64-element chunks. Memory usage is strictly O(W) via a power-of-two ring
//! buffer.

use std::collections::VecDeque;
use std::ops::Range;

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnView;
use databend_common_expression::DataBlock;
use databend_common_expression::aggregate::aggregate_function::AggregateCallRef;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::DecimalColumn;
use databend_common_expression::types::DecimalDataKind;
use databend_common_expression::types::DecimalType;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::i256;
use databend_common_expression::types::number::F32;
use databend_common_expression::types::number::F64;

use super::transform_window::RowPtr;
use super::transform_window::WindowBlockView;

/// Comparison semantics matching Databend's `MinMaxAnyState`:
/// - `strictly_better(candidate, current)` decides whether `candidate` replaces `current`
///   when scanning left-to-right (strict `<` for MIN, strict `>` for MAX, so ties keep
///   the leftmost element).
/// - `beats(new_val, old_val)` decides whether a newly pushed element at the right can
///   pop an older element from the monotonic stack/deque. Equal values pop ONLY when
///   they are bit-identical, preserving leftmost sign-bit tie-breaking for `-0.0` vs
///   `+0.0` (and distinct NaN payloads) in `F32`/`F64`.
trait RmqValue: Copy + Default {
    fn strictly_better<const IS_MAX: bool>(candidate: Self, current: Self) -> bool;
    fn beats<const IS_MAX: bool>(new_val: Self, old_val: Self) -> bool;
}

macro_rules! impl_exact_rmq_value {
    ($($ty:ty),* $(,)?) => {
        $(
            impl RmqValue for $ty {
                #[inline(always)]
                fn strictly_better<const IS_MAX: bool>(candidate: Self, current: Self) -> bool {
                    if IS_MAX {
                        candidate > current
                    } else {
                        candidate < current
                    }
                }

                #[inline(always)]
                fn beats<const IS_MAX: bool>(new_val: Self, old_val: Self) -> bool {
                    if IS_MAX {
                        new_val >= old_val
                    } else {
                        new_val <= old_val
                    }
                }
            }
        )*
    };
}

impl_exact_rmq_value!(i8, i16, i32, i64, i128, i256, u8, u16, u32, u64, bool);

impl RmqValue for F32 {
    #[inline(always)]
    fn strictly_better<const IS_MAX: bool>(candidate: Self, current: Self) -> bool {
        if IS_MAX {
            candidate > current
        } else {
            candidate < current
        }
    }

    #[inline(always)]
    fn beats<const IS_MAX: bool>(new_val: Self, old_val: Self) -> bool {
        if IS_MAX {
            new_val > old_val || (new_val == old_val && new_val.to_bits() == old_val.to_bits())
        } else {
            new_val < old_val || (new_val == old_val && new_val.to_bits() == old_val.to_bits())
        }
    }
}

impl RmqValue for F64 {
    #[inline(always)]
    fn strictly_better<const IS_MAX: bool>(candidate: Self, current: Self) -> bool {
        if IS_MAX {
            candidate > current
        } else {
            candidate < current
        }
    }

    #[inline(always)]
    fn beats<const IS_MAX: bool>(new_val: Self, old_val: Self) -> bool {
        if IS_MAX {
            new_val > old_val || (new_val == old_val && new_val.to_bits() == old_val.to_bits())
        } else {
            new_val < old_val || (new_val == old_val && new_val.to_bits() == old_val.to_bits())
        }
    }
}

#[inline(always)]
fn combine_opt<T: RmqValue, const IS_MAX: bool>(left: Option<T>, right: Option<T>) -> Option<T> {
    match (left, right) {
        (Some(a), Some(b)) => {
            if T::strictly_better::<IS_MAX>(b, a) {
                Some(b)
            } else {
                Some(a)
            }
        }
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Streaming bitmask-stack + chunk-64-deque RMQ core for a fixed-width scalar type `T`.
struct BitmaskRmqCore<T: RmqValue, const IS_MAX: bool> {
    /// Global row index corresponding to local position 0.
    origin: usize,
    /// Local index of the active window start (everything `< evicted_until` is dead).
    evicted_until: usize,
    /// Number of rows pushed since `origin`; active pushed range is `[evicted_until, pushed)`.
    pushed: usize,
    /// Monotonic-stack bitmask for position `pushed - 1` (bit `k` -> `pushed - 1 - k`).
    cur_mask: u64,
    /// Power-of-two ring buffer of values; `cap_mask == values.len().saturating_sub(1)`.
    values: Vec<T>,
    /// Power-of-two ring buffer of per-right-endpoint 64-bit masks.
    masks: Vec<u64>,
    cap_mask: usize,
    /// Monotonic deque of `(chunk_id, chunk_optimum)` for complete non-empty 64-element chunks.
    chunk_deque: VecDeque<(usize, T)>,
    /// Result of the most recently synced frame (`None` for empty or all-NULL frames).
    current_result: Option<T>,
}

impl<T: RmqValue, const IS_MAX: bool> BitmaskRmqCore<T, IS_MAX> {
    fn new() -> Self {
        Self {
            origin: 0,
            evicted_until: 0,
            pushed: 0,
            cur_mask: 0,
            values: Vec::new(),
            masks: Vec::new(),
            cap_mask: 0,
            chunk_deque: VecDeque::new(),
            current_result: None,
        }
    }

    #[inline]
    fn reset(&mut self) {
        self.origin = 0;
        self.evicted_until = 0;
        self.pushed = 0;
        self.cur_mask = 0;
        self.chunk_deque.clear();
        self.current_result = None;
    }

    #[inline]
    fn release(&mut self) {
        self.reset();
        self.values = Vec::new();
        self.masks = Vec::new();
        self.cap_mask = 0;
        self.chunk_deque = VecDeque::new();
    }

    #[cfg(test)]
    fn heap_capacities(&self) -> (usize, usize, usize) {
        (
            self.values.capacity(),
            self.masks.capacity(),
            self.chunk_deque.capacity(),
        )
    }

    #[inline]
    fn reset_at(&mut self, new_origin: usize) {
        self.origin = new_origin;
        self.evicted_until = 0;
        self.pushed = 0;
        self.cur_mask = 0;
        self.chunk_deque.clear();
        self.current_result = None;
    }

    #[cold]
    fn grow(&mut self) {
        let old_cap = self.values.len();
        let new_cap = (old_cap * 2).max(64);
        let new_mask = new_cap - 1;
        let mut new_values = vec![T::default(); new_cap];
        let mut new_masks = vec![0u64; new_cap];
        if old_cap > 0 {
            let old_mask = self.cap_mask;
            for idx in self.evicted_until..self.pushed {
                new_values[idx & new_mask] = self.values[idx & old_mask];
                new_masks[idx & new_mask] = self.masks[idx & old_mask];
            }
        }
        self.values = new_values;
        self.masks = new_masks;
        self.cap_mask = new_mask;
    }

    #[inline(always)]
    fn ensure_slot(&mut self, next_idx: usize) {
        if self.values.len() <= next_idx - self.evicted_until {
            self.grow();
        }
    }

    #[inline(always)]
    fn push_value(&mut self, val: T) {
        let i = self.pushed;
        self.ensure_slot(i);
        let cap_mask = self.cap_mask;

        // Bit 63 corresponds to `i - 64` and is shifted out on `(x << 1) | 1`.
        // Clear it first so we never read an index older than `i - 63`.
        let mut x = self.cur_mask & !(1u64 << 63);
        while x != 0 {
            let tz = x.trailing_zeros() as usize;
            let prev_idx = i - 1 - tz;
            if T::beats::<IS_MAX>(val, self.values[prev_idx & cap_mask]) {
                x &= x - 1;
            } else {
                break;
            }
        }
        let mask = (x << 1) | 1;
        self.cur_mask = mask;
        self.values[i & cap_mask] = val;
        self.masks[i & cap_mask] = mask;
        self.pushed = i + 1;

        if (i & 63) == 63 && self.evicted_until <= i - 63 {
            self.push_completed_chunk(i, mask);
        }
    }

    #[inline(always)]
    fn push_null(&mut self) {
        let i = self.pushed;
        self.ensure_slot(i);
        let cap_mask = self.cap_mask;

        let mask = self.cur_mask << 1;
        self.cur_mask = mask;
        self.values[i & cap_mask] = T::default();
        self.masks[i & cap_mask] = mask;
        self.pushed = i + 1;

        if (i & 63) == 63 && self.evicted_until <= i - 63 && mask != 0 {
            self.push_completed_chunk(i, mask);
        }
    }

    #[inline]
    fn push_completed_chunk(&mut self, end_idx: usize, mask: u64) {
        debug_assert_ne!(mask, 0);
        let chunk_start = end_idx - 63;
        let opt_idx = chunk_start + mask.leading_zeros() as usize;
        let chunk_val = self.values[opt_idx & self.cap_mask];
        let chunk_id = end_idx >> 6;
        while let Some(&(_, back_val)) = self.chunk_deque.back() {
            if T::beats::<IS_MAX>(chunk_val, back_val) {
                self.chunk_deque.pop_back();
            } else {
                break;
            }
        }
        self.chunk_deque.push_back((chunk_id, chunk_val));
    }

    #[inline]
    fn evict(&mut self, new_l: usize) {
        debug_assert!(new_l >= self.evicted_until && new_l <= self.pushed);
        if new_l == self.evicted_until {
            return;
        }
        self.evicted_until = new_l;
        let rem = self.pushed - new_l;
        if rem == 0 {
            self.cur_mask = 0;
        } else if rem < 64 {
            self.cur_mask &= (1u64 << rem) - 1;
        }
        let first_full_chunk = (new_l >> 6) + 1;
        while let Some(&(chunk_id, _)) = self.chunk_deque.front() {
            if chunk_id < first_full_chunk {
                self.chunk_deque.pop_front();
            } else {
                break;
            }
        }
    }

    #[inline(always)]
    fn query_within_64(&self, l: usize, r: usize) -> Option<T> {
        debug_assert!(l >= self.evicted_until && l <= r && r < self.pushed && r - l < 64);
        let span = r - l;
        let m = self.masks[r & self.cap_mask] << (63 - span);
        if m == 0 {
            None
        } else {
            let idx = l + m.leading_zeros() as usize;
            Some(self.values[idx & self.cap_mask])
        }
    }

    #[inline]
    fn query_active(&self) -> Option<T> {
        if self.evicted_until >= self.pushed {
            return None;
        }
        let l = self.evicted_until;
        let r = self.pushed - 1;
        let span = r - l;
        if span < 64 {
            return self.query_within_64(l, r);
        }
        let left = self.query_within_64(l, l + 63);
        let right = self.query_within_64(r - 63, r);
        if span < 128 {
            return combine_opt::<T, IS_MAX>(left, right);
        }
        let mid = self.chunk_deque.front().map(|&(_, v)| v);
        combine_opt::<T, IS_MAX>(combine_opt::<T, IS_MAX>(left, mid), right)
    }

    /// Synchronizes the RMQ window to `[frame_start, frame_end)` and updates `current_result`.
    fn sync_frame<F>(
        &mut self,
        blocks: &WindowBlockView<'_>,
        frame_start: RowPtr,
        frame_end: RowPtr,
        prev_frame_end: RowPtr,
        mut push_block_range: F,
    ) -> Result<()>
    where
        F: FnMut(&mut Self, &DataBlock, Range<usize>) -> Result<()>,
    {
        let start_idx = blocks.row_index(frame_start);
        let end_idx = blocks.row_index(frame_end);
        debug_assert!(start_idx <= end_idx);

        if start_idx == end_idx {
            self.reset();
            return Ok(());
        }

        let push_from = if self.pushed == 0 || start_idx >= self.origin + self.pushed {
            self.reset_at(start_idx);
            frame_start
        } else {
            debug_assert!(start_idx >= self.origin + self.evicted_until);
            debug_assert_eq!(self.origin + self.pushed, blocks.row_index(prev_frame_end));
            self.evict(start_idx - self.origin);
            prev_frame_end
        };

        blocks.for_each_range(push_from, frame_end, |_, data, range| {
            push_block_range(self, data, range)
        })?;

        debug_assert_eq!(self.origin + self.evicted_until, start_idx);
        debug_assert_eq!(self.origin + self.pushed, end_idx);
        self.current_result = self.query_active();
        Ok(())
    }
}

/// Zero-copy slice borrow from a plain non-encoded `Column` to avoid per-row
/// `Arc`/buffer clones when sliding one row at a time.
trait BorrowColumnSlice: ValueType
where Self::Scalar: RmqValue
{
    fn borrow_slice(col: &Column) -> Option<&[Self::Scalar]>;
}

macro_rules! impl_borrow_number_slice {
    ($(($variant:ident, $ty:ty)),* $(,)?) => {
        $(
            impl BorrowColumnSlice for NumberType<$ty> {
                #[inline(always)]
                fn borrow_slice(col: &Column) -> Option<&[$ty]> {
                    match col {
                        Column::Number(NumberColumn::$variant(buf)) => Some(buf.as_slice()),
                        _ => None,
                    }
                }
            }
        )*
    };
}

impl_borrow_number_slice!(
    (Int8, i8),
    (Int16, i16),
    (Int32, i32),
    (Int64, i64),
    (UInt8, u8),
    (UInt16, u16),
    (UInt32, u32),
    (UInt64, u64),
    (Float32, F32),
    (Float64, F64),
);

impl BorrowColumnSlice for DateType {
    #[inline(always)]
    fn borrow_slice(col: &Column) -> Option<&[i32]> {
        match col {
            Column::Date(buf) => Some(buf.as_slice()),
            _ => None,
        }
    }
}

impl BorrowColumnSlice for TimestampType {
    #[inline(always)]
    fn borrow_slice(col: &Column) -> Option<&[i64]> {
        match col {
            Column::Timestamp(buf) => Some(buf.as_slice()),
            _ => None,
        }
    }
}

macro_rules! impl_borrow_decimal_slice {
    ($(($variant:ident, $ty:ty)),* $(,)?) => {
        $(
            impl BorrowColumnSlice for DecimalType<$ty> {
                #[inline(always)]
                fn borrow_slice(col: &Column) -> Option<&[$ty]> {
                    match col {
                        Column::Decimal(DecimalColumn::$variant(buf, _)) => Some(buf.as_slice()),
                        _ => None,
                    }
                }
            }
        )*
    };
}

impl_borrow_decimal_slice!((Decimal64, i64), (Decimal128, i128), (Decimal256, i256),);

/// Pushes a slice of rows from a `BlockEntry` whose underlying non-null column has
/// `Column = Buffer<T::Scalar>` (numbers, dates, timestamps, decimals).
fn push_buffer_entry<A, const IS_MAX: bool>(
    core: &mut BitmaskRmqCore<A::Scalar, IS_MAX>,
    entry: &BlockEntry,
    range: Range<usize>,
) -> Result<()>
where
    A: BorrowColumnSlice,
    A::Scalar: RmqValue,
    A::Column: AsRef<[A::Scalar]>,
    for<'a> A::ScalarRef<'a>: Into<A::Scalar>,
{
    match entry {
        BlockEntry::Column(Column::Nullable(nullable)) => {
            if let Some(slice) = A::borrow_slice(nullable.column()) {
                let validity = nullable.validity();
                if validity.null_count() == 0 {
                    for &v in &slice[range] {
                        core.push_value(v);
                    }
                } else {
                    for row in range {
                        if unsafe { validity.get_bit_unchecked(row) } {
                            core.push_value(slice[row]);
                        } else {
                            core.push_null();
                        }
                    }
                }
                return Ok(());
            }
        }
        BlockEntry::Column(col) => {
            if let Some(slice) = A::borrow_slice(col) {
                for &v in &slice[range] {
                    core.push_value(v);
                }
                return Ok(());
            }
        }
        _ => {}
    }

    let (values_entry, validity_view) = entry.clone().split_nullable();
    match validity_view {
        ColumnView::Const(false, _) => {
            for _ in range {
                core.push_null();
            }
        }
        ColumnView::Const(true, _) => match values_entry.downcast::<A>()? {
            ColumnView::Column(buf) => {
                let slice = &buf.as_ref()[range];
                for &v in slice {
                    core.push_value(v);
                }
            }
            ColumnView::Const(scalar, _) => {
                for _ in range {
                    core.push_value(scalar);
                }
            }
            ColumnView::Encoded(view) => {
                for row in range {
                    let v: A::Scalar = unsafe { view.index_unchecked(row) }.into();
                    core.push_value(v);
                }
            }
        },
        ColumnView::Column(bitmap) => match values_entry.downcast::<A>()? {
            ColumnView::Column(buf) => {
                let slice = buf.as_ref();
                for row in range {
                    if unsafe { bitmap.get_bit_unchecked(row) } {
                        core.push_value(slice[row]);
                    } else {
                        core.push_null();
                    }
                }
            }
            ColumnView::Const(scalar, _) => {
                for row in range {
                    if unsafe { bitmap.get_bit_unchecked(row) } {
                        core.push_value(scalar);
                    } else {
                        core.push_null();
                    }
                }
            }
            ColumnView::Encoded(view) => {
                for row in range {
                    if unsafe { bitmap.get_bit_unchecked(row) } {
                        let v: A::Scalar = unsafe { view.index_unchecked(row) }.into();
                        core.push_value(v);
                    } else {
                        core.push_null();
                    }
                }
            }
        },
        ColumnView::Encoded(validity) => {
            let values_view = values_entry.downcast::<A>()?;
            for row in range {
                if unsafe { validity.index_unchecked(row) } {
                    let v: A::Scalar = unsafe { values_view.index_unchecked(row) }.into();
                    core.push_value(v);
                } else {
                    core.push_null();
                }
            }
        }
    }
    Ok(())
}

fn push_boolean_entry<const IS_MAX: bool>(
    core: &mut BitmaskRmqCore<bool, IS_MAX>,
    entry: &BlockEntry,
    range: Range<usize>,
) -> Result<()> {
    match entry {
        BlockEntry::Column(Column::Nullable(nullable)) => {
            if let Column::Boolean(bitmap) = nullable.column() {
                let validity = nullable.validity();
                if validity.null_count() == 0 {
                    for row in range {
                        core.push_value(unsafe { bitmap.get_bit_unchecked(row) });
                    }
                } else {
                    for row in range {
                        if unsafe { validity.get_bit_unchecked(row) } {
                            core.push_value(unsafe { bitmap.get_bit_unchecked(row) });
                        } else {
                            core.push_null();
                        }
                    }
                }
                return Ok(());
            }
        }
        BlockEntry::Column(Column::Boolean(bitmap)) => {
            for row in range {
                core.push_value(unsafe { bitmap.get_bit_unchecked(row) });
            }
            return Ok(());
        }
        _ => {}
    }

    let (values_entry, validity_view) = entry.clone().split_nullable();
    match validity_view {
        ColumnView::Const(false, _) => {
            for _ in range {
                core.push_null();
            }
        }
        ColumnView::Const(true, _) => match values_entry.downcast::<BooleanType>()? {
            ColumnView::Column(bitmap) => {
                for row in range {
                    core.push_value(unsafe { bitmap.get_bit_unchecked(row) });
                }
            }
            ColumnView::Const(scalar, _) => {
                for _ in range {
                    core.push_value(scalar);
                }
            }
            ColumnView::Encoded(view) => {
                for row in range {
                    core.push_value(unsafe { view.index_unchecked(row) });
                }
            }
        },
        ColumnView::Column(validity) => match values_entry.downcast::<BooleanType>()? {
            ColumnView::Column(bitmap) => {
                for row in range {
                    if unsafe { validity.get_bit_unchecked(row) } {
                        core.push_value(unsafe { bitmap.get_bit_unchecked(row) });
                    } else {
                        core.push_null();
                    }
                }
            }
            ColumnView::Const(scalar, _) => {
                for row in range {
                    if unsafe { validity.get_bit_unchecked(row) } {
                        core.push_value(scalar);
                    } else {
                        core.push_null();
                    }
                }
            }
            ColumnView::Encoded(view) => {
                for row in range {
                    if unsafe { validity.get_bit_unchecked(row) } {
                        core.push_value(unsafe { view.index_unchecked(row) });
                    } else {
                        core.push_null();
                    }
                }
            }
        },
        ColumnView::Encoded(validity) => {
            let values_view = values_entry.downcast::<BooleanType>()?;
            for row in range {
                if unsafe { validity.index_unchecked(row) } {
                    core.push_value(unsafe { values_view.index_unchecked(row) });
                } else {
                    core.push_null();
                }
            }
        }
    }
    Ok(())
}

#[inline]
fn write_result<T: ValueType>(val: Option<T::Scalar>, builder: &mut ColumnBuilder) {
    match builder {
        ColumnBuilder::Nullable(nullable) => match val {
            Some(v) => {
                let mut inner = T::downcast_builder(&mut nullable.builder);
                T::push_item_mut(&mut inner, T::to_scalar_ref(&v));
                nullable.validity.push(true);
            }
            None => {
                let mut inner = T::downcast_builder(&mut nullable.builder);
                T::push_default_mut(&mut inner);
                nullable.validity.push(false);
            }
        },
        other => {
            let mut inner = T::downcast_builder(other);
            match val {
                Some(v) => T::push_item_mut(&mut inner, T::to_scalar_ref(&v)),
                None => T::push_default_mut(&mut inner),
            }
        }
    }
}

enum RmqEngine {
    MinInt8(BitmaskRmqCore<i8, false>),
    MaxInt8(BitmaskRmqCore<i8, true>),
    MinInt16(BitmaskRmqCore<i16, false>),
    MaxInt16(BitmaskRmqCore<i16, true>),
    MinInt32(BitmaskRmqCore<i32, false>),
    MaxInt32(BitmaskRmqCore<i32, true>),
    MinInt64(BitmaskRmqCore<i64, false>),
    MaxInt64(BitmaskRmqCore<i64, true>),
    MinUInt8(BitmaskRmqCore<u8, false>),
    MaxUInt8(BitmaskRmqCore<u8, true>),
    MinUInt16(BitmaskRmqCore<u16, false>),
    MaxUInt16(BitmaskRmqCore<u16, true>),
    MinUInt32(BitmaskRmqCore<u32, false>),
    MaxUInt32(BitmaskRmqCore<u32, true>),
    MinUInt64(BitmaskRmqCore<u64, false>),
    MaxUInt64(BitmaskRmqCore<u64, true>),
    MinFloat32(BitmaskRmqCore<F32, false>),
    MaxFloat32(BitmaskRmqCore<F32, true>),
    MinFloat64(BitmaskRmqCore<F64, false>),
    MaxFloat64(BitmaskRmqCore<F64, true>),
    MinDate(BitmaskRmqCore<i32, false>),
    MaxDate(BitmaskRmqCore<i32, true>),
    MinTimestamp(BitmaskRmqCore<i64, false>),
    MaxTimestamp(BitmaskRmqCore<i64, true>),
    MinDecimal64(BitmaskRmqCore<i64, false>),
    MaxDecimal64(BitmaskRmqCore<i64, true>),
    MinDecimal128(BitmaskRmqCore<i128, false>),
    MaxDecimal128(BitmaskRmqCore<i128, true>),
    MinDecimal256(BitmaskRmqCore<i256, false>),
    MaxDecimal256(BitmaskRmqCore<i256, true>),
    MinBoolean(BitmaskRmqCore<bool, false>),
    MaxBoolean(BitmaskRmqCore<bool, true>),
}

macro_rules! dispatch_rmq_core {
    ($engine:expr, |$core:ident| $body:expr) => {
        match $engine {
            RmqEngine::MinInt8($core) => $body,
            RmqEngine::MaxInt8($core) => $body,
            RmqEngine::MinInt16($core) => $body,
            RmqEngine::MaxInt16($core) => $body,
            RmqEngine::MinInt32($core) => $body,
            RmqEngine::MaxInt32($core) => $body,
            RmqEngine::MinInt64($core) => $body,
            RmqEngine::MaxInt64($core) => $body,
            RmqEngine::MinUInt8($core) => $body,
            RmqEngine::MaxUInt8($core) => $body,
            RmqEngine::MinUInt16($core) => $body,
            RmqEngine::MaxUInt16($core) => $body,
            RmqEngine::MinUInt32($core) => $body,
            RmqEngine::MaxUInt32($core) => $body,
            RmqEngine::MinUInt64($core) => $body,
            RmqEngine::MaxUInt64($core) => $body,
            RmqEngine::MinFloat32($core) => $body,
            RmqEngine::MaxFloat32($core) => $body,
            RmqEngine::MinFloat64($core) => $body,
            RmqEngine::MaxFloat64($core) => $body,
            RmqEngine::MinDate($core) => $body,
            RmqEngine::MaxDate($core) => $body,
            RmqEngine::MinTimestamp($core) => $body,
            RmqEngine::MaxTimestamp($core) => $body,
            RmqEngine::MinDecimal64($core) => $body,
            RmqEngine::MaxDecimal64($core) => $body,
            RmqEngine::MinDecimal128($core) => $body,
            RmqEngine::MaxDecimal128($core) => $body,
            RmqEngine::MinDecimal256($core) => $body,
            RmqEngine::MaxDecimal256($core) => $body,
            RmqEngine::MinBoolean($core) => $body,
            RmqEngine::MaxBoolean($core) => $body,
        }
    };
}

/// Sliding-window `MIN`/`MAX` evaluator specialized for ordered fixed-width types.
pub(super) struct BitmaskRmqWindow {
    arg: usize,
    return_type: DataType,
    engine: RmqEngine,
}

impl BitmaskRmqWindow {
    /// Returns `Some(BitmaskRmqWindow)` if `agg` is a plain `min`/`max` over an
    /// ordered fixed-width type supported by the bitmask RMQ fast path.
    pub(super) fn try_create(agg: &AggregateCallRef, args: &[usize]) -> Option<Self> {
        let sig = agg.signature();
        if sig.distinct
            || !sig.params.is_empty()
            || !sig.order_by.is_empty()
            || sig.args_type.len() != 1
            || args.len() != 1
        {
            return None;
        }
        let is_max = if sig.name.eq_ignore_ascii_case("min") {
            false
        } else if sig.name.eq_ignore_ascii_case("max") {
            true
        } else {
            return None;
        };

        let arg_type = &sig.args_type[0];
        if arg_type.is_null() {
            return None;
        }

        let engine = match arg_type.remove_nullable() {
            DataType::Number(num) => match (num, is_max) {
                (NumberDataType::Int8, false) => RmqEngine::MinInt8(BitmaskRmqCore::new()),
                (NumberDataType::Int8, true) => RmqEngine::MaxInt8(BitmaskRmqCore::new()),
                (NumberDataType::Int16, false) => RmqEngine::MinInt16(BitmaskRmqCore::new()),
                (NumberDataType::Int16, true) => RmqEngine::MaxInt16(BitmaskRmqCore::new()),
                (NumberDataType::Int32, false) => RmqEngine::MinInt32(BitmaskRmqCore::new()),
                (NumberDataType::Int32, true) => RmqEngine::MaxInt32(BitmaskRmqCore::new()),
                (NumberDataType::Int64, false) => RmqEngine::MinInt64(BitmaskRmqCore::new()),
                (NumberDataType::Int64, true) => RmqEngine::MaxInt64(BitmaskRmqCore::new()),
                (NumberDataType::UInt8, false) => RmqEngine::MinUInt8(BitmaskRmqCore::new()),
                (NumberDataType::UInt8, true) => RmqEngine::MaxUInt8(BitmaskRmqCore::new()),
                (NumberDataType::UInt16, false) => RmqEngine::MinUInt16(BitmaskRmqCore::new()),
                (NumberDataType::UInt16, true) => RmqEngine::MaxUInt16(BitmaskRmqCore::new()),
                (NumberDataType::UInt32, false) => RmqEngine::MinUInt32(BitmaskRmqCore::new()),
                (NumberDataType::UInt32, true) => RmqEngine::MaxUInt32(BitmaskRmqCore::new()),
                (NumberDataType::UInt64, false) => RmqEngine::MinUInt64(BitmaskRmqCore::new()),
                (NumberDataType::UInt64, true) => RmqEngine::MaxUInt64(BitmaskRmqCore::new()),
                (NumberDataType::Float32, false) => RmqEngine::MinFloat32(BitmaskRmqCore::new()),
                (NumberDataType::Float32, true) => RmqEngine::MaxFloat32(BitmaskRmqCore::new()),
                (NumberDataType::Float64, false) => RmqEngine::MinFloat64(BitmaskRmqCore::new()),
                (NumberDataType::Float64, true) => RmqEngine::MaxFloat64(BitmaskRmqCore::new()),
            },
            DataType::Date => {
                if is_max {
                    RmqEngine::MaxDate(BitmaskRmqCore::new())
                } else {
                    RmqEngine::MinDate(BitmaskRmqCore::new())
                }
            }
            DataType::Timestamp => {
                if is_max {
                    RmqEngine::MaxTimestamp(BitmaskRmqCore::new())
                } else {
                    RmqEngine::MinTimestamp(BitmaskRmqCore::new())
                }
            }
            DataType::Decimal(size) => match (size.data_kind(), is_max) {
                (DecimalDataKind::Decimal64, false) => {
                    RmqEngine::MinDecimal64(BitmaskRmqCore::new())
                }
                (DecimalDataKind::Decimal64, true) => {
                    RmqEngine::MaxDecimal64(BitmaskRmqCore::new())
                }
                (DecimalDataKind::Decimal128, false) => {
                    RmqEngine::MinDecimal128(BitmaskRmqCore::new())
                }
                (DecimalDataKind::Decimal128, true) => {
                    RmqEngine::MaxDecimal128(BitmaskRmqCore::new())
                }
                (DecimalDataKind::Decimal256, false) => {
                    RmqEngine::MinDecimal256(BitmaskRmqCore::new())
                }
                (DecimalDataKind::Decimal256, true) => {
                    RmqEngine::MaxDecimal256(BitmaskRmqCore::new())
                }
            },
            DataType::Boolean => {
                if is_max {
                    RmqEngine::MaxBoolean(BitmaskRmqCore::new())
                } else {
                    RmqEngine::MinBoolean(BitmaskRmqCore::new())
                }
            }
            _ => return None,
        };

        Some(Self {
            arg: args[0],
            return_type: sig.return_type.clone(),
            engine,
        })
    }

    #[inline]
    pub(super) fn return_type(&self) -> DataType {
        self.return_type.clone()
    }

    #[inline]
    pub(super) fn reset(&mut self) {
        dispatch_rmq_core!(&mut self.engine, |core| core.reset());
    }

    #[inline]
    pub(super) fn release(&mut self) {
        dispatch_rmq_core!(&mut self.engine, |core| core.release());
    }

    #[cfg(test)]
    pub(super) fn heap_capacities(&self) -> (usize, usize, usize) {
        dispatch_rmq_core!(&self.engine, |core| core.heap_capacities())
    }

    pub(super) fn sync_frame(
        &mut self,
        blocks: &WindowBlockView<'_>,
        frame_start: RowPtr,
        frame_end: RowPtr,
        prev_frame_end: RowPtr,
    ) -> Result<()> {
        let arg = self.arg;
        macro_rules! sync_buf {
            ($core:expr, $ty:ty) => {
                $core.sync_frame(blocks, frame_start, frame_end, prev_frame_end, |c, d, r| {
                    push_buffer_entry::<$ty, _>(c, d.get_by_offset(arg), r)
                })
            };
        }
        match &mut self.engine {
            RmqEngine::MinInt8(c) => sync_buf!(c, NumberType<i8>),
            RmqEngine::MaxInt8(c) => sync_buf!(c, NumberType<i8>),
            RmqEngine::MinInt16(c) => sync_buf!(c, NumberType<i16>),
            RmqEngine::MaxInt16(c) => sync_buf!(c, NumberType<i16>),
            RmqEngine::MinInt32(c) => sync_buf!(c, NumberType<i32>),
            RmqEngine::MaxInt32(c) => sync_buf!(c, NumberType<i32>),
            RmqEngine::MinInt64(c) => sync_buf!(c, NumberType<i64>),
            RmqEngine::MaxInt64(c) => sync_buf!(c, NumberType<i64>),
            RmqEngine::MinUInt8(c) => sync_buf!(c, NumberType<u8>),
            RmqEngine::MaxUInt8(c) => sync_buf!(c, NumberType<u8>),
            RmqEngine::MinUInt16(c) => sync_buf!(c, NumberType<u16>),
            RmqEngine::MaxUInt16(c) => sync_buf!(c, NumberType<u16>),
            RmqEngine::MinUInt32(c) => sync_buf!(c, NumberType<u32>),
            RmqEngine::MaxUInt32(c) => sync_buf!(c, NumberType<u32>),
            RmqEngine::MinUInt64(c) => sync_buf!(c, NumberType<u64>),
            RmqEngine::MaxUInt64(c) => sync_buf!(c, NumberType<u64>),
            RmqEngine::MinFloat32(c) => sync_buf!(c, NumberType<F32>),
            RmqEngine::MaxFloat32(c) => sync_buf!(c, NumberType<F32>),
            RmqEngine::MinFloat64(c) => sync_buf!(c, NumberType<F64>),
            RmqEngine::MaxFloat64(c) => sync_buf!(c, NumberType<F64>),
            RmqEngine::MinDate(c) => sync_buf!(c, DateType),
            RmqEngine::MaxDate(c) => sync_buf!(c, DateType),
            RmqEngine::MinTimestamp(c) => sync_buf!(c, TimestampType),
            RmqEngine::MaxTimestamp(c) => sync_buf!(c, TimestampType),
            RmqEngine::MinDecimal64(c) => sync_buf!(c, DecimalType<i64>),
            RmqEngine::MaxDecimal64(c) => sync_buf!(c, DecimalType<i64>),
            RmqEngine::MinDecimal128(c) => sync_buf!(c, DecimalType<i128>),
            RmqEngine::MaxDecimal128(c) => sync_buf!(c, DecimalType<i128>),
            RmqEngine::MinDecimal256(c) => sync_buf!(c, DecimalType<i256>),
            RmqEngine::MaxDecimal256(c) => sync_buf!(c, DecimalType<i256>),
            RmqEngine::MinBoolean(c) => {
                c.sync_frame(blocks, frame_start, frame_end, prev_frame_end, |c, d, r| {
                    push_boolean_entry(c, d.get_by_offset(arg), r)
                })
            }
            RmqEngine::MaxBoolean(c) => {
                c.sync_frame(blocks, frame_start, frame_end, prev_frame_end, |c, d, r| {
                    push_boolean_entry(c, d.get_by_offset(arg), r)
                })
            }
        }
    }

    #[inline]
    pub(super) fn merge_result(&self, builder: &mut ColumnBuilder) -> Result<()> {
        match &self.engine {
            RmqEngine::MinInt8(c) => write_result::<NumberType<i8>>(c.current_result, builder),
            RmqEngine::MaxInt8(c) => write_result::<NumberType<i8>>(c.current_result, builder),
            RmqEngine::MinInt16(c) => write_result::<NumberType<i16>>(c.current_result, builder),
            RmqEngine::MaxInt16(c) => write_result::<NumberType<i16>>(c.current_result, builder),
            RmqEngine::MinInt32(c) => write_result::<NumberType<i32>>(c.current_result, builder),
            RmqEngine::MaxInt32(c) => write_result::<NumberType<i32>>(c.current_result, builder),
            RmqEngine::MinInt64(c) => write_result::<NumberType<i64>>(c.current_result, builder),
            RmqEngine::MaxInt64(c) => write_result::<NumberType<i64>>(c.current_result, builder),
            RmqEngine::MinUInt8(c) => write_result::<NumberType<u8>>(c.current_result, builder),
            RmqEngine::MaxUInt8(c) => write_result::<NumberType<u8>>(c.current_result, builder),
            RmqEngine::MinUInt16(c) => write_result::<NumberType<u16>>(c.current_result, builder),
            RmqEngine::MaxUInt16(c) => write_result::<NumberType<u16>>(c.current_result, builder),
            RmqEngine::MinUInt32(c) => write_result::<NumberType<u32>>(c.current_result, builder),
            RmqEngine::MaxUInt32(c) => write_result::<NumberType<u32>>(c.current_result, builder),
            RmqEngine::MinUInt64(c) => write_result::<NumberType<u64>>(c.current_result, builder),
            RmqEngine::MaxUInt64(c) => write_result::<NumberType<u64>>(c.current_result, builder),
            RmqEngine::MinFloat32(c) => write_result::<NumberType<F32>>(c.current_result, builder),
            RmqEngine::MaxFloat32(c) => write_result::<NumberType<F32>>(c.current_result, builder),
            RmqEngine::MinFloat64(c) => write_result::<NumberType<F64>>(c.current_result, builder),
            RmqEngine::MaxFloat64(c) => write_result::<NumberType<F64>>(c.current_result, builder),
            RmqEngine::MinDate(c) => write_result::<DateType>(c.current_result, builder),
            RmqEngine::MaxDate(c) => write_result::<DateType>(c.current_result, builder),
            RmqEngine::MinTimestamp(c) => write_result::<TimestampType>(c.current_result, builder),
            RmqEngine::MaxTimestamp(c) => write_result::<TimestampType>(c.current_result, builder),
            RmqEngine::MinDecimal64(c) => {
                write_result::<DecimalType<i64>>(c.current_result, builder)
            }
            RmqEngine::MaxDecimal64(c) => {
                write_result::<DecimalType<i64>>(c.current_result, builder)
            }
            RmqEngine::MinDecimal128(c) => {
                write_result::<DecimalType<i128>>(c.current_result, builder)
            }
            RmqEngine::MaxDecimal128(c) => {
                write_result::<DecimalType<i128>>(c.current_result, builder)
            }
            RmqEngine::MinDecimal256(c) => {
                write_result::<DecimalType<i256>>(c.current_result, builder)
            }
            RmqEngine::MaxDecimal256(c) => {
                write_result::<DecimalType<i256>>(c.current_result, builder)
            }
            RmqEngine::MinBoolean(c) => write_result::<BooleanType>(c.current_result, builder),
            RmqEngine::MaxBoolean(c) => write_result::<BooleanType>(c.current_result, builder),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;

    fn brute_force<T: RmqValue, const IS_MAX: bool>(data: &[Option<T>]) -> Option<T> {
        let mut best: Option<T> = None;
        for &item in data {
            if let Some(v) = item {
                best = match best {
                    None => Some(v),
                    Some(cur) if T::strictly_better::<IS_MAX>(v, cur) => Some(v),
                    Some(cur) => Some(cur),
                };
            }
        }
        best
    }

    fn run_core_differential<T, const IS_MAX: bool, EqFn>(
        data: &[Option<T>],
        frames: &[(usize, usize)],
        eq: EqFn,
    ) where
        T: RmqValue + std::fmt::Debug,
        EqFn: Fn(Option<T>, Option<T>) -> bool,
    {
        let mut core = BitmaskRmqCore::<T, IS_MAX>::new();
        for &(l, r) in frames {
            if l == r {
                core.reset();
            } else {
                let push_from = if core.pushed == 0 || l >= core.origin + core.pushed {
                    core.reset_at(l);
                    l
                } else {
                    core.evict(l - core.origin);
                    core.origin + core.pushed
                };
                for &item in &data[push_from..r] {
                    match item {
                        Some(v) => core.push_value(v),
                        None => core.push_null(),
                    }
                }
                core.current_result = core.query_active();
            }
            let expected = brute_force::<T, IS_MAX>(&data[l..r]);
            assert!(
                eq(core.current_result, expected),
                "mismatch on [{l}, {r}): actual={:?}, expected={:?}",
                core.current_result,
                expected
            );
        }
    }

    #[test]
    fn test_rmq_core_chunk_boundaries_and_nulls() {
        let mut rng = StdRng::seed_from_u64(0x1234_5678);
        let n = 600;
        let data: Vec<Option<i64>> = (0..n)
            .map(|i| {
                // Include an all-NULL block spanning multiple chunks (200..340).
                if (200..340).contains(&i) || rng.gen_range(0..5) == 0 {
                    None
                } else {
                    Some(rng.gen_range(-20..20))
                }
            })
            .collect();

        // Sweep across critical window sizes around 64 and 128 boundaries.
        for width in [1usize, 2, 63, 64, 65, 127, 128, 129, 200] {
            let frames: Vec<(usize, usize)> = (0usize..n)
                .map(|i| (i.saturating_sub(width - 1), i + 1))
                .collect();
            run_core_differential::<i64, false, _>(&data, &frames, |a, b| a == b);
            run_core_differential::<i64, true, _>(&data, &frames, |a, b| a == b);
        }

        // Random monotonic frames with empty windows, peer repeats, and disjoint jumps.
        let mut frames = Vec::new();
        let mut l = 0usize;
        let mut r = 0usize;
        for _ in 0..800 {
            let mode = rng.gen_range(0..10);
            if mode == 0 {
                // Repeat exact frame (peer group).
            } else if mode == 1 {
                // Disjoint jump.
                l = (r + rng.gen_range(0..15)).min(n);
                r = (l + rng.gen_range(0..180)).min(n);
            } else {
                l = (l + rng.gen_range(0..8)).min(n);
                r = r.max(l);
                r = (r + rng.gen_range(0..12)).min(n);
            }
            frames.push((l, r));
        }
        run_core_differential::<i64, false, _>(&data, &frames, |a, b| a == b);
        run_core_differential::<i64, true, _>(&data, &frames, |a, b| a == b);
    }

    #[test]
    fn test_rmq_core_float_bit_exact_signed_zero_and_nan() {
        let mut rng = StdRng::seed_from_u64(0x9abc_def0);
        let pool = [
            None,
            Some(F64::from(-0.0)),
            Some(F64::from(0.0)),
            Some(F64::from(1.0)),
            Some(F64::from(-1.0)),
            Some(F64::from(f64::NEG_INFINITY)),
            Some(F64::from(f64::INFINITY)),
            Some(F64::from(f64::NAN)),
        ];
        let n = 400;
        let data: Vec<Option<F64>> = (0..n).map(|_| pool[rng.gen_range(0..pool.len())]).collect();

        let bit_eq = |a: Option<F64>, b: Option<F64>| match (a, b) {
            (None, None) => true,
            (Some(x), Some(y)) => x.to_bits() == y.to_bits(),
            _ => false,
        };

        for width in [2usize, 3, 63, 64, 65, 128, 129, 160] {
            let frames: Vec<(usize, usize)> = (0usize..n)
                .map(|i| (i.saturating_sub(width - 1), i + 1))
                .collect();
            run_core_differential::<F64, false, _>(&data, &frames, bit_eq);
            run_core_differential::<F64, true, _>(&data, &frames, bit_eq);
        }
    }

    #[test]
    fn test_rmq_core_ring_buffer_stays_bounded() {
        let mut core = BitmaskRmqCore::<i64, false>::new();
        let w = 30;
        for i in 0..10_000usize {
            let l = i.saturating_sub(w - 1);
            core.evict(l);
            core.push_value((i as i64 * 17) % 101);
            let _ = core.query_active();
        }
        assert_eq!(core.values.len(), 64);
        assert_eq!(core.masks.len(), 64);
    }

    #[test]
    fn test_rmq_window_types_const_and_null_blocks() -> Result<()> {
        use std::collections::VecDeque;

        use databend_common_column::bitmap::MutableBitmap;
        use databend_common_expression::Column;
        use databend_common_expression::FromData;
        use databend_common_expression::Scalar;
        use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
        use databend_common_expression::types::DateType;
        use databend_common_expression::types::DecimalSize;
        use databend_common_expression::types::Int64Type;
        use databend_common_expression::types::NumberScalar;
        use databend_common_expression::types::TimestampType;
        use databend_common_functions::aggregates::AGGR_REGISTRY;

        use crate::processors::transforms::window::transform_window::WindowBlock;
        use crate::processors::transforms::window::window_function::WindowFuncAggImpl;

        let check_blocks = |agg_name: &str, blocks: Vec<DataBlock>| -> Result<()> {
            let arg_type = blocks[0].get_by_offset(0).data_type();
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name: agg_name,
                params: &[],
                args_type: &[arg_type],
                distinct: false,
                order_by: &[],
            })?;
            let mut rmq = BitmaskRmqWindow::try_create(&agg, &[0])
                .expect("supported type should construct BitmaskRmqWindow");
            let single = WindowFuncAggImpl::try_create(agg.clone(), vec![0])?;
            let ret_type = rmq.return_type();

            let mut queue = VecDeque::new();
            let mut total = 0;
            for b in blocks {
                let n = b.num_rows();
                queue.push_back(WindowBlock {
                    builder: ColumnBuilder::with_capacity(&ret_type, n),
                    block: b,
                    start_row_index: total,
                });
                total += n;
            }
            let view = WindowBlockView::new(&queue, 0, total);
            let ptr_of = |idx: usize| {
                for (bi, wb) in queue.iter().enumerate() {
                    let end = wb.start_row_index + wb.block.num_rows();
                    if idx < end {
                        return RowPtr::new(bi, idx - wb.start_row_index);
                    }
                }
                RowPtr::new(queue.len(), 0)
            };

            let mut actual = ColumnBuilder::with_capacity(&ret_type, total);
            let mut expected = ColumnBuilder::with_capacity(&ret_type, total);
            let mut prev_end = RowPtr::new(0, 0);
            for i in 0..total {
                let l = i.saturating_sub(68);
                let r = i + 1;
                let s_ptr = ptr_of(l);
                let e_ptr = ptr_of(r);
                rmq.sync_frame(&view, s_ptr, e_ptr, prev_end)?;
                rmq.merge_result(&mut actual)?;

                single.reset();
                view.for_each_range(s_ptr, e_ptr, |_, data, range| {
                    let cols = single.arg_columns(data);
                    for row in range {
                        single.accumulate_row(cols, row)?;
                    }
                    Ok(())
                })?;
                single.merge_result(&mut expected)?;
                prev_end = e_ptr;
            }
            assert_eq!(actual.build(), expected.build());
            Ok(())
        };

        // Const nullable blocks + all-null block + normal column block.
        let i64_nullable = DataType::Number(NumberDataType::Int64).wrap_nullable();
        let blocks = vec![
            DataBlock::new(
                vec![BlockEntry::new_const_column(
                    i64_nullable.clone(),
                    Scalar::Null,
                    70,
                )],
                70,
            ),
            DataBlock::new(
                vec![BlockEntry::new_const_column(
                    i64_nullable.clone(),
                    Scalar::Number(NumberScalar::Int64(42)),
                    30,
                )],
                30,
            ),
            DataBlock::new_from_columns(vec![
                Int64Type::from_data((0..80).map(|i| (i * 37) % 19 - 9).collect::<Vec<_>>())
                    .wrap_nullable(None),
            ]),
        ];
        check_blocks("min", blocks.clone())?;
        check_blocks("max", blocks)?;

        // Date, Timestamp, Boolean (nullable), Decimal64/128/256.
        let mut bool_val = MutableBitmap::with_capacity(140);
        let mut bool_valid = MutableBitmap::with_capacity(140);
        for i in 0..140 {
            bool_val.push(i % 7 == 0);
            bool_valid.push(i % 3 != 0);
        }
        let bool_col = Column::Boolean(bool_val.into()).wrap_nullable(Some(bool_valid.into()));
        check_blocks("min", vec![DataBlock::new_from_columns(vec![
            bool_col.clone(),
        ])])?;
        check_blocks("max", vec![DataBlock::new_from_columns(vec![bool_col])])?;

        let date_col = DateType::from_data((0..140).map(|i| (i * 13) % 50).collect::<Vec<_>>());
        check_blocks("min", vec![DataBlock::new_from_columns(vec![
            date_col.clone(),
        ])])?;
        check_blocks("max", vec![DataBlock::new_from_columns(vec![date_col])])?;

        let ts_col =
            TimestampType::from_data((0..140).map(|i| ((i * 97) % 73) as i64).collect::<Vec<_>>());
        check_blocks("min", vec![DataBlock::new_from_columns(vec![
            ts_col.clone(),
        ])])?;
        check_blocks("max", vec![DataBlock::new_from_columns(vec![ts_col])])?;

        let dec64_size = DecimalSize::new(10, 2)?;
        let dec64_col = DecimalType::<i64>::upcast_column_with_type(
            (0..140)
                .map(|i| (i * 19) % 41 - 20)
                .collect::<Vec<i64>>()
                .into(),
            &DataType::Decimal(dec64_size),
        );
        check_blocks("min", vec![DataBlock::new_from_columns(vec![
            dec64_col.clone(),
        ])])?;
        check_blocks("max", vec![DataBlock::new_from_columns(vec![dec64_col])])?;

        let dec128_size = DecimalSize::new(30, 4)?;
        let dec128_col = DecimalType::<i128>::upcast_column_with_type(
            (0..140)
                .map(|i| ((i * 23) % 53 - 26) as i128)
                .collect::<Vec<i128>>()
                .into(),
            &DataType::Decimal(dec128_size),
        );
        check_blocks("min", vec![DataBlock::new_from_columns(vec![
            dec128_col.clone(),
        ])])?;
        check_blocks("max", vec![DataBlock::new_from_columns(vec![dec128_col])])?;

        let dec256_size = DecimalSize::new(60, 6)?;
        let dec256_col = DecimalType::<i256>::upcast_column_with_type(
            (0..140)
                .map(|i| i256::new(((i * 29) % 61 - 30) as i128))
                .collect::<Vec<i256>>()
                .into(),
            &DataType::Decimal(dec256_size),
        );
        check_blocks("min", vec![DataBlock::new_from_columns(vec![
            dec256_col.clone(),
        ])])?;
        check_blocks("max", vec![DataBlock::new_from_columns(vec![dec256_col])])?;

        // DataType::Null must NOT select BitmaskRmqWindow.
        let null_min = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "min",
            params: &[],
            args_type: &[DataType::Null],
            distinct: false,
            order_by: &[],
        })?;
        assert!(BitmaskRmqWindow::try_create(&null_min, &[0]).is_none());

        Ok(())
    }
}
