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

//! Generic O(1)-amortized Two-Stack Sliding Window Aggregator (SWAG) for
//! associative, order-independent `AggregateCall`s.
//!
//! The active window `[window_start, window_end)` is partitioned at `split` into:
//! - `front`: suffix aggregates `[i, split)` for `i in window_start..split`, stored
//!   bottom-to-top so `front.top()` holds `[window_start, split)`.
//! - `back`: `back_rows` holding `RowPtr`s for `[split, window_end)` and `back_state`
//!   holding their running aggregate.
//!
//! Advancing `frame_start` pops from `front` in O(1); when `frame_start > split`,
//! the surviving suffix of `back_rows` is rebalanced into `front` in reverse order
//! and `back` is reset BEFORE pushing new rows `[prev_frame_end, frame_end)`.
//! Thus every row is accumulated at most twice and both `front` and `back` strictly
//! contain only rows from the current active window, avoiding float cancellation
//! (no subtraction) and spurious out-of-window decimal/interval overflows.

use std::alloc::Layout;
use std::alloc::alloc;
use std::alloc::dealloc;
use std::alloc::handle_alloc_error;
use std::alloc::realloc;
use std::ptr::NonNull;

use databend_common_base::runtime::drop_guard;
use databend_common_exception::Result;
use databend_common_expression::AggrState;
use databend_common_expression::AggrStateLoc;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::StateAddr;
use databend_common_expression::aggregate::aggregate_function::AggregateCallRef;
use databend_common_expression::aggregate_function::get_states_layout;
use databend_common_expression::types::DataType;

use super::transform_window::RowPtr;
use super::transform_window::WindowBlockView;

/// Returns whether `agg` is associative, order-independent, and safe to execute
/// via two-stack partial state merging (`merge_states` does not consume `rhs`).
pub(super) fn is_eligible_for_two_stack(agg: &AggregateCallRef) -> bool {
    let sig = agg.signature();
    if sig.distinct || !sig.params.is_empty() || !sig.order_by.is_empty() {
        return false;
    }
    let name = sig.name.to_ascii_lowercase();
    let base = name.strip_suffix("_if").unwrap_or(&name);
    // Checked Decimal/Interval sum/avg accumulators validate every intermediate
    // sum, so reversing accumulation order during SWAG rebalance can overflow on
    // inputs whose left-to-right scan succeeds.
    if matches!(base, "sum" | "avg")
        && sig.args_type.first().is_some_and(|dt| {
            matches!(
                dt.remove_nullable(),
                DataType::Decimal(_) | DataType::Interval
            )
        })
    {
        return false;
    }
    matches!(
        base,
        "count"
            | "sum"
            | "sum0"
            | "sum_zero"
            | "avg"
            | "min"
            | "max"
            | "bool_and"
            | "booland_agg"
            | "bool_or"
            | "boolor_agg"
            | "stddev_pop"
            | "std"
            | "stddev_samp"
            | "stddev"
            | "var_pop"
            | "variance_pop"
            | "var_samp"
            | "variance_samp"
            | "variance"
            | "covar_pop"
            | "covar_samp"
            | "skewness"
            | "skew"
            | "kurtosis"
    )
}

fn requires_left_first_merge(agg: &AggregateCallRef) -> bool {
    let name = agg.signature().name.to_ascii_lowercase();
    let base = name.strip_suffix("_if").unwrap_or(&name);
    matches!(base, "min" | "max")
}

/// Contiguous, properly-aligned buffer of aggregate states supporting zero-sized
/// states (`stride == 0`), reusable capacity across partitions, and exact drop
/// tracking for states with `need_manual_drop() == true`.
struct AlignedStateVec {
    ptr: NonNull<u8>,
    len: usize,
    cap: usize,
    stride: usize,
    align: usize,
}

impl AlignedStateVec {
    fn new(layout: Layout) -> Self {
        let padded = layout.pad_to_align();
        let stride = padded.size();
        let align = padded.align();
        Self {
            ptr: NonNull::dangling(),
            len: 0,
            cap: if stride == 0 { usize::MAX } else { 0 },
            stride,
            align,
        }
    }

    #[inline(always)]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline(always)]
    fn len(&self) -> usize {
        self.len
    }

    #[inline(always)]
    fn addr_at(&self, index: usize) -> StateAddr {
        debug_assert!(index < self.cap);
        if self.stride == 0 {
            StateAddr::from(self.ptr)
        } else {
            unsafe { StateAddr::from(self.ptr.as_ptr().add(index * self.stride)) }
        }
    }

    #[inline(always)]
    fn top_addr(&self) -> StateAddr {
        debug_assert!(self.len > 0);
        self.addr_at(self.len - 1)
    }

    fn reserve_total(&mut self, required: usize) {
        if self.stride == 0 || required <= self.cap {
            return;
        }
        let new_cap = required.next_power_of_two().max(16);
        let new_size = new_cap
            .checked_mul(self.stride)
            .expect("aggregate state stack allocation overflow");
        let new_layout =
            Layout::from_size_align(new_size, self.align).expect("invalid aggregate state layout");

        let new_ptr = if self.cap == 0 {
            unsafe { alloc(new_layout) }
        } else {
            let old_layout =
                Layout::from_size_align(self.cap * self.stride, self.align).expect("valid layout");
            unsafe { realloc(self.ptr.as_ptr(), old_layout, new_size) }
        };
        self.ptr = NonNull::new(new_ptr).unwrap_or_else(|| handle_alloc_error(new_layout));
        self.cap = new_cap;
    }

    #[inline]
    fn pop_n(&mut self, n: usize, agg: &AggregateCallRef, loc: &[AggrStateLoc], manual_drop: bool) {
        debug_assert!(n <= self.len);
        let new_len = self.len - n;
        if manual_drop {
            for idx in new_len..self.len {
                let addr = self.addr_at(idx);
                unsafe {
                    agg.drop_state(AggrState::new(addr, loc));
                }
            }
        }
        self.len = new_len;
    }

    #[inline]
    fn clear(&mut self, agg: &AggregateCallRef, loc: &[AggrStateLoc], manual_drop: bool) {
        let len = self.len;
        self.pop_n(len, agg, loc, manual_drop);
    }

    fn release(&mut self, agg: &AggregateCallRef, loc: &[AggrStateLoc], manual_drop: bool) {
        self.clear(agg, loc, manual_drop);
        if self.stride > 0 && self.cap > 0 {
            let layout =
                Layout::from_size_align(self.cap * self.stride, self.align).expect("valid layout");
            unsafe {
                dealloc(self.ptr.as_ptr(), layout);
            }
            self.ptr = NonNull::dangling();
            self.cap = 0;
        }
    }

    /// Copies the bytes of slot `src_idx` into slot `dst_idx`.
    /// Caller must ensure `!manual_drop` (POD state) and `src_idx != dst_idx`.
    #[inline(always)]
    unsafe fn copy_pod_slot(&self, src_idx: usize, dst_idx: usize) {
        debug_assert_ne!(src_idx, dst_idx);
        if self.stride > 0 {
            let src = unsafe { self.ptr.as_ptr().add(src_idx * self.stride) };
            let dst = unsafe { self.ptr.as_ptr().add(dst_idx * self.stride) };
            unsafe { std::ptr::copy_nonoverlapping(src, dst, self.stride) };
        }
    }

    /// Copies the bytes of slot `src_idx` into an external `StateAddr`.
    /// Caller must ensure `!manual_drop` (POD state).
    #[inline(always)]
    unsafe fn copy_pod_slot_to(&self, src_idx: usize, dst: *mut u8) {
        if self.stride > 0 {
            let src = unsafe { self.ptr.as_ptr().add(src_idx * self.stride) };
            unsafe { std::ptr::copy_nonoverlapping(src, dst, self.stride) };
        }
    }
}

impl Drop for AlignedStateVec {
    fn drop(&mut self) {
        debug_assert_eq!(
            self.len, 0,
            "AlignedStateVec dropped with un-dropped aggregate states"
        );
        if self.stride > 0 && self.cap > 0 {
            let layout =
                Layout::from_size_align(self.cap * self.stride, self.align).expect("valid layout");
            unsafe {
                dealloc(self.ptr.as_ptr(), layout);
            }
        }
    }
}

/// Fixed 3-slot aligned storage for `back`, `scratch`, and `empty` aggregate states.
struct FixedStates {
    ptr: NonNull<u8>,
    stride: usize,
    align: usize,
}

impl FixedStates {
    const BACK: usize = 0;
    const SCRATCH: usize = 1;
    const EMPTY: usize = 2;
    const COUNT: usize = 3;

    fn new(layout: Layout) -> Self {
        let padded = layout.pad_to_align();
        let stride = padded.size();
        let align = padded.align();
        let ptr = if stride == 0 {
            NonNull::dangling()
        } else {
            let total = Layout::from_size_align(stride * Self::COUNT, align)
                .expect("invalid fixed aggregate state layout");
            let raw = unsafe { alloc(total) };
            NonNull::new(raw).unwrap_or_else(|| handle_alloc_error(total))
        };
        Self { ptr, stride, align }
    }

    #[inline(always)]
    fn raw_ptr(&self, slot: usize) -> *mut u8 {
        debug_assert!(slot < Self::COUNT);
        if self.stride == 0 {
            self.ptr.as_ptr()
        } else {
            unsafe { self.ptr.as_ptr().add(slot * self.stride) }
        }
    }

    #[inline(always)]
    fn addr(&self, slot: usize) -> StateAddr {
        StateAddr::from(self.raw_ptr(slot))
    }
}

impl Drop for FixedStates {
    fn drop(&mut self) {
        if self.stride > 0 {
            let total = Layout::from_size_align(self.stride * Self::COUNT, self.align)
                .expect("valid layout");
            unsafe {
                dealloc(self.ptr.as_ptr(), total);
            }
        }
    }
}

/// Generic two-stack sliding window aggregator.
pub(super) struct TwoStackWindow {
    agg: AggregateCallRef,
    loc: Box<[AggrStateLoc]>,
    args: Vec<usize>,
    manual_drop: bool,
    preserve_left_first: bool,

    front: AlignedStateVec,
    back_rows: Vec<RowPtr>,
    fixed: FixedStates,

    back_initialized: bool,
    scratch_initialized: bool,
    empty_initialized: bool,
    scratch_valid: bool,

    /// Active window global index range `[window_start, window_end)`, split at `split`.
    window_start: usize,
    split: usize,
    window_end: usize,
}

unsafe impl Send for TwoStackWindow {}

impl TwoStackWindow {
    pub(super) fn try_create(agg: AggregateCallRef, args: Vec<usize>) -> Result<Self> {
        let mut states_layout = get_states_layout(std::slice::from_ref(&agg))?;
        let layout = states_layout.layout;
        let loc = states_layout.states_loc.pop().unwrap();
        let manual_drop = agg.state().need_manual_drop();
        let preserve_left_first = requires_left_first_merge(&agg);

        let fixed = FixedStates::new(layout);
        let front = AlignedStateVec::new(layout);

        let mut this = Self {
            agg,
            loc,
            args,
            manual_drop,
            preserve_left_first,
            front,
            back_rows: Vec::new(),
            fixed,
            back_initialized: false,
            scratch_initialized: false,
            empty_initialized: false,
            scratch_valid: false,
            window_start: 0,
            split: 0,
            window_end: 0,
        };
        this.agg.init_state(AggrState::new(
            this.fixed.addr(FixedStates::EMPTY),
            &this.loc,
        ));
        this.empty_initialized = true;
        this.reset_back_state();
        Ok(this)
    }

    #[inline]
    pub(super) fn return_type(&self) -> DataType {
        self.agg.signature().return_type.clone()
    }

    #[inline]
    fn reset_back_state(&mut self) {
        let addr = self.fixed.addr(FixedStates::BACK);
        if self.back_initialized && self.manual_drop {
            self.back_initialized = false;
            unsafe {
                self.agg.drop_state(AggrState::new(addr, &self.loc));
            }
        }
        self.agg.init_state(AggrState::new(addr, &self.loc));
        self.back_initialized = true;
    }

    #[inline]
    fn reset_scratch_state(&mut self) {
        let addr = self.fixed.addr(FixedStates::SCRATCH);
        if self.scratch_initialized && self.manual_drop {
            self.scratch_initialized = false;
            unsafe {
                self.agg.drop_state(AggrState::new(addr, &self.loc));
            }
        }
        self.agg.init_state(AggrState::new(addr, &self.loc));
        self.scratch_initialized = true;
    }

    #[inline]
    pub(super) fn reset(&mut self) {
        self.front.clear(&self.agg, &self.loc, self.manual_drop);
        if !self.back_rows.is_empty() || !self.back_initialized {
            self.back_rows.clear();
            self.reset_back_state();
        }
        self.scratch_valid = false;
        self.window_start = 0;
        self.split = 0;
        self.window_end = 0;
    }

    pub(super) fn release(&mut self) {
        self.front.release(&self.agg, &self.loc, self.manual_drop);
        self.back_rows = Vec::new();
        if self.manual_drop {
            if self.back_initialized {
                self.back_initialized = false;
                unsafe {
                    self.agg.drop_state(AggrState::new(
                        self.fixed.addr(FixedStates::BACK),
                        &self.loc,
                    ));
                }
            }
            if self.scratch_initialized {
                self.scratch_initialized = false;
                unsafe {
                    self.agg.drop_state(AggrState::new(
                        self.fixed.addr(FixedStates::SCRATCH),
                        &self.loc,
                    ));
                }
            }
        } else {
            self.back_initialized = false;
            self.scratch_initialized = false;
        }
        self.scratch_valid = false;
        self.window_start = 0;
        self.split = 0;
        self.window_end = 0;
    }

    #[cfg(test)]
    pub(super) fn heap_capacities(&self) -> (usize, usize) {
        let front_cap = if self.front.stride == 0 {
            0
        } else {
            self.front.cap
        };
        (front_cap, self.back_rows.capacity())
    }

    fn push_back_range(
        &mut self,
        blocks: &WindowBlockView<'_>,
        start: RowPtr,
        end: RowPtr,
    ) -> Result<()> {
        if !self.back_initialized {
            self.reset_back_state();
        }
        let back_addr = self.fixed.addr(FixedStates::BACK);
        let agg = &self.agg;
        let loc = &self.loc;
        let args = &self.args;
        let back_rows = &mut self.back_rows;

        blocks.for_each_range(start, end, |block_idx, data, range| {
            let cols = ProjectedBlock::project(args, data);
            back_rows.reserve(range.len());
            for row in range {
                agg.accumulate_row(AggrState::new(back_addr, loc), cols, row)?;
                back_rows.push(RowPtr::new(block_idx, row));
            }
            Ok(())
        })
    }

    fn rebalance_back_into_front(
        &mut self,
        blocks: &WindowBlockView<'_>,
        skip: usize,
    ) -> Result<()> {
        debug_assert!(self.front.is_empty());
        debug_assert!(skip < self.back_rows.len());

        let keep_count = self.back_rows.len() - skip;
        self.front.reserve_total(keep_count);

        let mut cached_block: Option<(usize, ProjectedBlock<'_>)> = None;

        for idx in (skip..self.back_rows.len()).rev() {
            let ptr = self.back_rows[idx];
            let cols = match cached_block {
                Some((b, cols)) if b == ptr.block => cols,
                _ => {
                    let data = blocks.block(ptr.block);
                    let cols = ProjectedBlock::project(&self.args, data);
                    cached_block = Some((ptr.block, cols));
                    cols
                }
            };

            let slot_idx = self.front.len();
            let slot_addr = self.front.addr_at(slot_idx);
            if slot_idx == 0 {
                self.agg.init_state(AggrState::new(slot_addr, &self.loc));
                self.front.len = 1;
                self.agg
                    .accumulate_row(AggrState::new(slot_addr, &self.loc), cols, ptr.row)?;
            } else if !self.manual_drop && !self.preserve_left_first {
                // POD fast path for order-independent states: copy previous suffix
                // state and accumulate this row.
                unsafe {
                    self.front.copy_pod_slot(slot_idx - 1, slot_idx);
                }
                self.front.len = slot_idx + 1;
                self.agg
                    .accumulate_row(AggrState::new(slot_addr, &self.loc), cols, ptr.row)?;
            } else {
                // Non-POD or tie-preserving (MIN/MAX) path: initialize fresh slot,
                // accumulate leftmost row first, then merge right-hand suffix so
                // left-to-right tie-breaking (e.g. TimestampTz offsets, signed zero
                // in MIN_IF/MAX_IF) is preserved and `slot_idx - 1` is never consumed.
                self.agg.init_state(AggrState::new(slot_addr, &self.loc));
                self.front.len = slot_idx + 1;
                self.agg
                    .accumulate_row(AggrState::new(slot_addr, &self.loc), cols, ptr.row)?;
                let prev_addr = self.front.addr_at(slot_idx - 1);
                self.agg.merge_states(
                    AggrState::new(slot_addr, &self.loc),
                    AggrState::new(prev_addr, &self.loc),
                )?;
            }
        }

        self.back_rows.clear();
        self.reset_back_state();
        Ok(())
    }

    pub(super) fn sync_frame(
        &mut self,
        blocks: &WindowBlockView<'_>,
        frame_start: RowPtr,
        frame_end: RowPtr,
        prev_frame_end: RowPtr,
    ) -> Result<()> {
        let start_idx = blocks.row_index(frame_start);
        let end_idx = blocks.row_index(frame_end);
        debug_assert!(start_idx <= end_idx);

        // Identical frame (e.g. RANGE peer group): keep current stacks and cached scratch.
        if start_idx == self.window_start && end_idx == self.window_end {
            return Ok(());
        }
        self.scratch_valid = false;

        if start_idx == end_idx {
            self.front.clear(&self.agg, &self.loc, self.manual_drop);
            if !self.back_rows.is_empty() {
                self.back_rows.clear();
                self.reset_back_state();
            }
            self.window_start = start_idx;
            self.split = start_idx;
            self.window_end = end_idx;
            return Ok(());
        }

        if self.window_start == self.window_end || start_idx >= self.window_end {
            // Fresh start or disjoint jump.
            self.front.clear(&self.agg, &self.loc, self.manual_drop);
            if !self.back_rows.is_empty() {
                self.back_rows.clear();
                self.reset_back_state();
            }
            self.window_start = start_idx;
            self.split = start_idx;
            self.window_end = start_idx;

            self.push_back_range(blocks, frame_start, frame_end)?;
            self.window_end = end_idx;
            return Ok(());
        }

        // Overlapping slide: evict `[window_start, start_idx)` BEFORE pushing new rows
        // so `back` never mixes evicted elements with newly entering elements.
        debug_assert!(start_idx >= self.window_start);
        debug_assert_eq!(self.window_end, blocks.row_index(prev_frame_end));

        if start_idx <= self.split {
            let pop_count = start_idx - self.window_start;
            if pop_count > 0 {
                self.front
                    .pop_n(pop_count, &self.agg, &self.loc, self.manual_drop);
                self.window_start = start_idx;
            }
        } else {
            self.front.clear(&self.agg, &self.loc, self.manual_drop);
            let skip = start_idx - self.split;
            self.rebalance_back_into_front(blocks, skip)?;
            self.window_start = start_idx;
            self.split = self.window_end;
        }

        if end_idx > self.window_end {
            self.push_back_range(blocks, prev_frame_end, frame_end)?;
            self.window_end = end_idx;
        }

        debug_assert_eq!(self.front.len(), self.split - self.window_start);
        debug_assert_eq!(self.back_rows.len(), self.window_end - self.split);
        Ok(())
    }

    #[inline]
    pub(super) fn merge_result(&mut self, builder: &mut ColumnBuilder) -> Result<()> {
        if self.window_start == self.window_end {
            return self.agg.merge_result_read_only(
                AggrState::new(self.fixed.addr(FixedStates::EMPTY), &self.loc),
                builder,
            );
        }

        if self.front.is_empty() {
            return self.agg.merge_result_read_only(
                AggrState::new(self.fixed.addr(FixedStates::BACK), &self.loc),
                builder,
            );
        }

        if self.back_rows.is_empty() {
            return self
                .agg
                .merge_result_read_only(AggrState::new(self.front.top_addr(), &self.loc), builder);
        }

        if !self.scratch_valid {
            let scratch_addr = self.fixed.addr(FixedStates::SCRATCH);
            let back_addr = self.fixed.addr(FixedStates::BACK);
            if !self.manual_drop {
                unsafe {
                    self.front.copy_pod_slot_to(
                        self.front.len() - 1,
                        self.fixed.raw_ptr(FixedStates::SCRATCH),
                    );
                }
                self.scratch_initialized = true;
                self.agg.merge_states(
                    AggrState::new(scratch_addr, &self.loc),
                    AggrState::new(back_addr, &self.loc),
                )?;
            } else {
                self.reset_scratch_state();
                let front_addr = self.front.top_addr();
                self.agg.merge_states(
                    AggrState::new(scratch_addr, &self.loc),
                    AggrState::new(front_addr, &self.loc),
                )?;
                self.agg.merge_states(
                    AggrState::new(scratch_addr, &self.loc),
                    AggrState::new(back_addr, &self.loc),
                )?;
            }
            self.scratch_valid = true;
        }

        self.agg.merge_result_read_only(
            AggrState::new(self.fixed.addr(FixedStates::SCRATCH), &self.loc),
            builder,
        )
    }
}

impl Drop for TwoStackWindow {
    fn drop(&mut self) {
        drop_guard(|| {
            self.front.clear(&self.agg, &self.loc, self.manual_drop);
            if self.manual_drop {
                if self.back_initialized {
                    self.back_initialized = false;
                    unsafe {
                        self.agg.drop_state(AggrState::new(
                            self.fixed.addr(FixedStates::BACK),
                            &self.loc,
                        ));
                    }
                }
                if self.scratch_initialized {
                    self.scratch_initialized = false;
                    unsafe {
                        self.agg.drop_state(AggrState::new(
                            self.fixed.addr(FixedStates::SCRATCH),
                            &self.loc,
                        ));
                    }
                }
                if self.empty_initialized {
                    self.empty_initialized = false;
                    unsafe {
                        self.agg.drop_state(AggrState::new(
                            self.fixed.addr(FixedStates::EMPTY),
                            &self.loc,
                        ));
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::alloc::Layout;
    use std::collections::VecDeque;
    use std::fmt;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_column::bitmap::MutableBitmap;
    use databend_common_exception::Result;
    use databend_common_expression::AggrStateType;
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::StateSerdeItem;
    use databend_common_expression::aggregate::aggregate_function::AggregateCall;
    use databend_common_expression::aggregate::aggregate_function::AggregateFeatures;
    use databend_common_expression::aggregate::aggregate_function::AggregateSignature;
    use databend_common_expression::aggregate::aggregate_function::AggregateStateDescription;
    use databend_common_expression::aggregate::aggregate_function::AggregateStateSet;
    use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
    use databend_common_expression::aggregate_function::DistinctPolicy;
    use databend_common_expression::aggregate_function::EagerAggregation;
    use databend_common_expression::aggregate_function::FunctionInputLayout;
    use databend_common_expression::aggregate_function::SortPolicy;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::UInt64Type;
    use databend_common_expression::types::number::F64;
    use databend_common_functions::aggregates::AGGR_REGISTRY;
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;
    use crate::processors::transforms::window::transform_window::WindowBlock;
    use crate::processors::transforms::window::window_function::WindowFuncAggImpl;

    struct CountingState {
        inits: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
        sum: i64,
    }

    impl Drop for CountingState {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct CountingManualDropAgg {
        inits: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
    }

    impl fmt::Display for CountingManualDropAgg {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "counting_manual_drop_agg")
        }
    }

    impl AggregateCall for CountingManualDropAgg {
        fn signature(&self) -> &AggregateSignature {
            static SIG: std::sync::LazyLock<AggregateSignature> =
                std::sync::LazyLock::new(|| AggregateSignature {
                    name: "sum".to_string(),
                    params: vec![],
                    args_type: vec![DataType::Number(NumberDataType::Int64)],
                    distinct: false,
                    order_by: vec![],
                    return_type: DataType::Number(NumberDataType::Int64),
                });
            &SIG
        }

        fn features(&self) -> &AggregateFeatures {
            static FEATURES: AggregateFeatures = AggregateFeatures {
                eager_aggregation: EagerAggregation::Unsupported,
                supports_filter: false,
                supports_state: false,
                sort_policy: SortPolicy::Unsupported,
                distinct_policy: DistinctPolicy::Unsupported,
                category: "",
                description: "",
                definition: "",
                example: "",
                hide_doc: false,
            };
            &FEATURES
        }

        fn input_layout(&self) -> &FunctionInputLayout {
            &FunctionInputLayout::Identity
        }

        fn state(&self) -> &AggregateStateDescription {
            static STATE: std::sync::LazyLock<AggregateStateDescription> =
                std::sync::LazyLock::new(|| {
                    AggregateStateDescription::new(
                        vec![AggrStateType::Custom(Layout::new::<CountingState>())],
                        vec![StateSerdeItem::DataType(DataType::Number(
                            NumberDataType::Int64,
                        ))],
                    )
                    .with_manual_drop(true)
                });
            &STATE
        }

        fn init_state(&self, state: AggrState<'_>) {
            self.inits.fetch_add(1, Ordering::SeqCst);
            let inits = self.inits.clone();
            let drops = self.drops.clone();
            state.write(|| CountingState {
                inits,
                drops,
                sum: 0,
            });
        }

        fn accumulate(&self, _state: AggrState<'_>, _columns: ProjectedBlock<'_>) -> Result<()> {
            Ok(())
        }

        fn accumulate_keys(
            &self,
            _states: AggregateStateSet<'_>,
            _columns: ProjectedBlock<'_>,
        ) -> Result<()> {
            Ok(())
        }

        fn accumulate_row(
            &self,
            state: AggrState<'_>,
            columns: ProjectedBlock<'_>,
            row: usize,
        ) -> Result<()> {
            let v = columns[0]
                .downcast::<databend_common_expression::types::Int64Type>()?
                .index(row)
                .unwrap();
            state.get::<CountingState>().sum += v;
            Ok(())
        }

        fn accumulate_row_count(&self, _state: AggrState<'_>, _rows: usize) -> Result<()> {
            Ok(())
        }

        fn serialize(
            &self,
            _states: AggregateStateSet<'_>,
            _builders: &mut [ColumnBuilder],
        ) -> Result<()> {
            Ok(())
        }

        fn merge_serialized(
            &self,
            _states: AggregateStateSet<'_>,
            _state: &BlockEntry,
        ) -> Result<()> {
            Ok(())
        }

        fn merge_states(&self, state: AggrState<'_>, rhs: AggrState<'_>) -> Result<()> {
            let rhs_sum = rhs.get_ref::<CountingState>().sum;
            let _ = &rhs.get_ref::<CountingState>().inits;
            state.get::<CountingState>().sum += rhs_sum;
            Ok(())
        }

        fn merge_result(&self, state: AggrState<'_>, builder: &mut ColumnBuilder) -> Result<()> {
            builder.push(databend_common_expression::ScalarRef::Number(
                databend_common_expression::types::NumberScalar::Int64(
                    state.get_ref::<CountingState>().sum,
                ),
            ));
            Ok(())
        }

        fn merge_result_read_only(
            &self,
            state: AggrState<'_>,
            builder: &mut ColumnBuilder,
        ) -> Result<()> {
            self.merge_result(state, builder)
        }

        unsafe fn drop_state(&self, state: AggrState<'_>) {
            let state = state.get::<CountingState>();
            unsafe { std::ptr::drop_in_place(state) };
        }
    }

    fn make_window_blocks(
        blocks: Vec<DataBlock>,
        return_type: &DataType,
    ) -> (VecDeque<WindowBlock>, usize) {
        let mut queue = VecDeque::new();
        let mut start_row_index = 0;
        for block in blocks {
            let n = block.num_rows();
            queue.push_back(WindowBlock {
                builder: ColumnBuilder::with_capacity(return_type, n),
                block,
                start_row_index,
            });
            start_row_index += n;
        }
        (queue, start_row_index)
    }

    fn row_ptr_of(blocks: &VecDeque<WindowBlock>, global_idx: usize) -> RowPtr {
        for (b_idx, wb) in blocks.iter().enumerate() {
            let end = wb.start_row_index + wb.block.num_rows();
            if global_idx < end {
                return RowPtr::new(b_idx, global_idx - wb.start_row_index);
            }
        }
        RowPtr::new(blocks.len(), 0)
    }

    fn run_differential(
        agg: AggregateCallRef,
        args: Vec<usize>,
        data_blocks: Vec<DataBlock>,
        frames: &[(usize, usize)],
    ) -> Result<Column> {
        let ret_type = agg.signature().return_type.clone();
        let (wb_queue, total_rows) = make_window_blocks(data_blocks, &ret_type);
        let view = WindowBlockView::new(&wb_queue, 0, total_rows);

        let mut two_stack = TwoStackWindow::try_create(agg.clone(), args.clone())?;
        let single = WindowFuncAggImpl::try_create(agg, args)?;

        let mut actual_builder = ColumnBuilder::with_capacity(&ret_type, frames.len());
        let mut expected_builder = ColumnBuilder::with_capacity(&ret_type, frames.len());

        let mut prev_end = RowPtr::new(0, 0);
        for &(l, r) in frames {
            let start = row_ptr_of(&wb_queue, l);
            let end = row_ptr_of(&wb_queue, r);

            two_stack.sync_frame(&view, start, end, prev_end)?;
            two_stack.merge_result(&mut actual_builder)?;

            single.reset();
            view.for_each_range(start, end, |_, data, range| {
                let cols = single.arg_columns(data);
                for row in range {
                    single.accumulate_row(cols, row)?;
                }
                Ok(())
            })?;
            single.merge_result(&mut expected_builder)?;

            prev_end = end;
        }

        let actual = actual_builder.build();
        let expected = expected_builder.build();
        assert_eq!(actual, expected);
        Ok(actual)
    }

    #[test]
    fn test_two_stack_eligibility() -> Result<()> {
        let int_ty = DataType::Number(NumberDataType::Int64);
        let u64_ty = DataType::Number(NumberDataType::UInt64);
        let bool_ty = DataType::Boolean;
        for (name, args) in [
            ("count", vec![]),
            ("count", vec![int_ty.clone()]),
            ("count_if", vec![bool_ty.clone()]),
            ("sum", vec![int_ty.clone()]),
            ("sum_if", vec![int_ty.clone(), bool_ty.clone()]),
            ("sum0", vec![u64_ty.clone()]),
            ("avg", vec![int_ty.clone()]),
            ("min", vec![DataType::String]),
            ("max", vec![DataType::String]),
            ("bool_and", vec![bool_ty.clone()]),
            ("bool_or", vec![bool_ty.clone()]),
            ("stddev_pop", vec![int_ty.clone()]),
            ("stddev_samp", vec![int_ty.clone()]),
            ("var_pop", vec![int_ty.clone()]),
            ("var_samp", vec![int_ty.clone()]),
            ("covar_pop", vec![int_ty.clone(), int_ty.clone()]),
            ("skewness", vec![int_ty.clone()]),
            ("kurtosis", vec![int_ty.clone()]),
        ] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: &args,
                distinct: false,
                order_by: &[],
            })?;
            assert!(is_eligible_for_two_stack(&agg), "{name} should be eligible");
        }

        for (name, args, distinct) in [
            ("any", vec![int_ty.clone()], false),
            ("any_value", vec![int_ty.clone()], false),
            ("arg_min", vec![int_ty.clone(), int_ty.clone()], false),
            ("arg_max", vec![int_ty.clone(), int_ty.clone()], false),
            ("array_agg", vec![int_ty.clone()], false),
            ("count_distinct", vec![int_ty.clone()], false),
            ("sum", vec![int_ty.clone()], true),
            ("sum_state", vec![int_ty.clone()], false),
        ] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: &args,
                distinct,
                order_by: &[],
            })?;
            assert!(
                !is_eligible_for_two_stack(&agg),
                "{name} (distinct={distinct}) must not be eligible"
            );
        }
        Ok(())
    }

    #[test]
    fn test_two_stack_differential_exact_and_string_and_if() -> Result<()> {
        let mut rng = StdRng::seed_from_u64(0xbeef_cafe);
        let n = 180;
        let block_sizes = [1, 3, 7, 16, 40, 113];
        let mut ints = Vec::with_capacity(n);
        let mut uints = Vec::with_capacity(n);
        let mut int_validity = MutableBitmap::with_capacity(n);
        let mut bools = Vec::with_capacity(n);
        let mut conds = Vec::with_capacity(n);
        let mut strings = Vec::with_capacity(n);
        for _ in 0..n {
            int_validity.push(rng.gen_range(0..4) != 0);
            ints.push(rng.gen_range(-100..100));
            uints.push(rng.gen_range(0..100u64));
            bools.push(rng.gen_bool(0.5));
            conds.push(rng.gen_bool(0.4));
            strings.push(format!("s_{:03}", rng.gen_range(0..30)));
        }

        let mut blocks = Vec::new();
        let mut offset = 0;
        let validity_bitmap: databend_common_column::bitmap::Bitmap = int_validity.into();
        for &sz in &block_sizes {
            if offset >= n {
                break;
            }
            let end = (offset + sz).min(n);
            let len = end - offset;
            let int_col = Int64Type::from_data(ints[offset..end].to_vec())
                .wrap_nullable(Some(validity_bitmap.clone().sliced(offset, len)));
            let uint_col = UInt64Type::from_data(uints[offset..end].to_vec())
                .wrap_nullable(Some(validity_bitmap.clone().sliced(offset, len)));
            let bool_col = BooleanType::from_data(bools[offset..end].to_vec());
            let cond_col = BooleanType::from_data(conds[offset..end].to_vec());
            let str_col = StringType::from_data(strings[offset..end].to_vec());
            blocks.push(DataBlock::new_from_columns(vec![
                int_col, bool_col, cond_col, str_col, uint_col,
            ]));
            offset = end;
        }

        let mut frames = Vec::new();
        let mut l = 0usize;
        let mut r = 0usize;
        for _ in 0..300 {
            match rng.gen_range(0..10) {
                0 => {}
                1 => {
                    l = (r + rng.gen_range(0..5)).min(n);
                    r = (l + rng.gen_range(0..35)).min(n);
                }
                2 => {
                    l = r;
                }
                _ => {
                    l = (l + rng.gen_range(0..4)).min(n);
                    r = r.max(l);
                    r = (r + rng.gen_range(0..6)).min(n);
                }
            }
            frames.push((l, r));
        }

        let nullable_i64 = DataType::Number(NumberDataType::Int64).wrap_nullable();
        let nullable_u64 = DataType::Number(NumberDataType::UInt64).wrap_nullable();
        for (name, args_type, arg_offsets) in [
            ("count", vec![], vec![]),
            ("count", vec![nullable_i64.clone()], vec![0]),
            ("count_if", vec![DataType::Boolean], vec![2]),
            ("sum", vec![nullable_i64.clone()], vec![0]),
            ("sum0", vec![nullable_u64], vec![4]),
            (
                "sum_if",
                vec![nullable_i64.clone(), DataType::Boolean],
                vec![0, 2],
            ),
            ("bool_and", vec![DataType::Boolean], vec![1]),
            ("bool_or", vec![DataType::Boolean], vec![1]),
            ("min", vec![DataType::String], vec![3]),
            ("max", vec![DataType::String], vec![3]),
            ("min_if", vec![DataType::String, DataType::Boolean], vec![
                3, 2,
            ]),
        ] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: &args_type,
                distinct: false,
                order_by: &[],
            })?;
            run_differential(agg, arg_offsets, blocks.clone(), &frames)?;
        }

        // Also test zero-sized DataType::Null aggregate state.
        let null_block = DataBlock::new_from_columns(vec![Column::Null { len: n }]);
        let null_sum = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: &[DataType::Null],
            distinct: false,
            order_by: &[],
        })?;
        run_differential(null_sum, vec![0], vec![null_block], &frames)?;
        Ok(())
    }

    #[test]
    fn test_two_stack_avoids_float_cancellation() -> Result<()> {
        let block = DataBlock::new_from_columns(vec![Float64Type::from_data(vec![
            F64::from(1e20),
            F64::from(1.0),
            F64::from(2.0),
        ])]);
        let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: &[DataType::Number(NumberDataType::Float64)],
            distinct: false,
            order_by: &[],
        })?;
        // Slide [0, 2) -> [1, 3): subtraction would yield 1e20 + 1.0 - 1e20 = 0.0,
        // whereas two-stack produces the exact 1.0 + 2.0 = 3.0.
        let out = run_differential(agg, vec![0], vec![block], &[(0, 2), (1, 3)])?;
        assert_eq!(
            out.index(1).unwrap().as_number().unwrap().as_float64(),
            Some(&F64::from(3.0))
        );
        Ok(())
    }

    #[test]
    fn test_two_stack_manual_drop_exact_lifecycle() -> Result<()> {
        let inits = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let agg: AggregateCallRef = Arc::new(CountingManualDropAgg {
            inits: inits.clone(),
            drops: drops.clone(),
        });
        let block =
            DataBlock::new_from_columns(vec![Int64Type::from_data((1..=20).collect::<Vec<_>>())]);
        let (wb_queue, total_rows) =
            make_window_blocks(vec![block], &DataType::Number(NumberDataType::Int64));
        let view = WindowBlockView::new(&wb_queue, 0, total_rows);

        {
            let mut two_stack = TwoStackWindow::try_create(agg, vec![0])?;
            let mut builder =
                ColumnBuilder::with_capacity(&DataType::Number(NumberDataType::Int64), 20);
            let mut prev_end = RowPtr::new(0, 0);
            for i in 0usize..20 {
                let start = row_ptr_of(&wb_queue, i.saturating_sub(4));
                let end = row_ptr_of(&wb_queue, i + 1);
                two_stack.sync_frame(&view, start, end, prev_end)?;
                two_stack.merge_result(&mut builder)?;
                prev_end = end;
            }
            two_stack.reset();
            let col = builder.build();
            // Last frame is rows 15..20 -> values 16+17+18+19+20 = 90.
            assert_eq!(
                col.index(19).unwrap().as_number().unwrap().as_int64(),
                Some(&90)
            );
        }

        assert_eq!(
            inits.load(Ordering::SeqCst),
            drops.load(Ordering::SeqCst),
            "every initialized manual-drop state must be dropped exactly once"
        );
        Ok(())
    }

    #[test]
    fn test_two_stack_excludes_checked_overflow_decimal_and_interval() -> Result<()> {
        use databend_common_expression::types::DecimalSize;

        let dec18 = DataType::Decimal(DecimalSize::new_unchecked(18, 0));
        let dec18_null = dec18.wrap_nullable();
        let interval = DataType::Interval;
        let interval_null = interval.wrap_nullable();

        for (name, args_type, expected) in [
            ("sum", vec![dec18.clone()], false),
            ("sum", vec![dec18_null.clone()], false),
            ("sum_if", vec![dec18.clone(), DataType::Boolean], false),
            ("avg", vec![dec18.clone()], false),
            ("avg", vec![dec18_null.clone()], false),
            ("avg_if", vec![dec18.clone(), DataType::Boolean], false),
            ("sum", vec![interval.clone()], false),
            ("sum", vec![interval_null.clone()], false),
            ("sum_if", vec![interval, DataType::Boolean], false),
            ("sum", vec![DataType::Number(NumberDataType::Int64)], true),
            ("avg", vec![DataType::Number(NumberDataType::Float64)], true),
            ("min", vec![dec18.clone()], true),
            ("count", vec![dec18], true),
        ] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: &args_type,
                distinct: false,
                order_by: &[],
            })?;
            assert_eq!(
                is_eligible_for_two_stack(&agg),
                expected,
                "eligibility mismatch for {name}({args_type:?})"
            );
        }
        Ok(())
    }

    #[test]
    fn test_two_stack_covar_empty_back_large_means() -> Result<()> {
        let mut validity = MutableBitmap::with_capacity(5);
        for v in [false, false, true, true, false] {
            validity.push(v);
        }
        let col = Float64Type::from_data(vec![
            F64::from(0.0),
            F64::from(0.0),
            F64::from(1e200),
            F64::from(1e200),
            F64::from(0.0),
        ])
        .wrap_nullable(Some(validity.into()));
        let block = DataBlock::new_from_columns(vec![col]);
        let nullable_f64 = DataType::Number(NumberDataType::Float64).wrap_nullable();
        let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "covar_pop",
            params: &[],
            args_type: &[nullable_f64.clone(), nullable_f64],
            distinct: false,
            order_by: &[],
        })?;
        // ROWS BETWEEN 3 PRECEDING AND CURRENT ROW across 5 rows:
        // At row 4 ([1, 5)), front holds rows 1..4 (two 1e200 samples) and back holds row 4 (NULL).
        let frames = [(0, 1), (0, 2), (0, 3), (0, 4), (1, 5)];
        let out = run_differential(agg, vec![0, 0], vec![block], &frames)?;
        let last = out.index(4).unwrap();
        let val = last.as_number().unwrap().as_float64().unwrap();
        assert_eq!(*val, F64::from(0.0));
        Ok(())
    }

    #[test]
    fn test_two_stack_preserves_leftmost_ties_for_pod_min_max() -> Result<()> {
        use databend_common_column::types::months_days_micros;
        use databend_common_column::types::timestamp_tz;
        use databend_common_expression::types::IntervalType;
        use databend_common_expression::types::TimestampTzType;

        // 1. TIMESTAMP_TZ: same UTC instant with offsets +0000, +0100, +0200.
        let tz0 = timestamp_tz::new(1_704_067_200_000_000, 0);
        let tz1 = timestamp_tz::new(1_704_067_200_000_000, 3600);
        let tz2 = timestamp_tz::new(1_704_067_200_000_000, 7200);
        let tz_block =
            DataBlock::new_from_columns(vec![TimestampTzType::from_data(vec![tz0, tz1, tz2])]);
        let suffix_frames = [(0, 3), (1, 3), (2, 3)];
        for name in ["min", "max"] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: &[DataType::TimestampTz],
                distinct: false,
                order_by: &[],
            })?;
            let out = run_differential(agg, vec![0], vec![tz_block.clone()], &suffix_frames)?;
            let expected = TimestampTzType::from_data(vec![tz0, tz1, tz2]).wrap_nullable(None);
            assert!(
                out.same_stored_values(&expected).iter().all(|eq| eq),
                "{name}(TIMESTAMP_TZ) must preserve leftmost offset representation"
            );
        }

        // 2. INTERVAL: equal duration (1 month == 30 days) with distinct representations.
        let one_month = months_days_micros::new(1, 0, 0);
        let thirty_days = months_days_micros::new(0, 30, 0);
        let iv_block = DataBlock::new_from_columns(vec![IntervalType::from_data(vec![
            one_month,
            thirty_days,
            one_month,
        ])]);
        for name in ["min", "max"] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: &[DataType::Interval],
                distinct: false,
                order_by: &[],
            })?;
            let out = run_differential(agg, vec![0], vec![iv_block.clone()], &suffix_frames)?;
            let expected = IntervalType::from_data(vec![one_month, thirty_days, one_month])
                .wrap_nullable(None);
            assert!(
                out.same_stored_values(&expected).iter().all(|eq| eq),
                "{name}(INTERVAL) must preserve leftmost representation"
            );
        }

        // 3. MIN_IF / MAX_IF on Float64 signed zeros (-0.0 vs +0.0).
        let f_block = DataBlock::new_from_columns(vec![
            Float64Type::from_data(vec![F64::from(-0.0), F64::from(0.0), F64::from(-0.0)]),
            BooleanType::from_data(vec![true, true, true]),
        ]);
        for name in ["min_if", "max_if"] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: &[DataType::Number(NumberDataType::Float64), DataType::Boolean],
                distinct: false,
                order_by: &[],
            })?;
            let out = run_differential(agg, vec![0, 1], vec![f_block.clone()], &suffix_frames)?;
            let expected =
                Float64Type::from_data(vec![F64::from(-0.0), F64::from(0.0), F64::from(-0.0)])
                    .wrap_nullable(None);
            assert!(
                out.same_stored_values(&expected).iter().all(|eq| eq),
                "{name}(F64) must preserve leftmost signed zero"
            );
        }
        Ok(())
    }

    #[test]
    fn test_two_stack_release_frees_buffers_and_drops_states() -> Result<()> {
        let inits = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let agg: AggregateCallRef = Arc::new(CountingManualDropAgg {
            inits: inits.clone(),
            drops: drops.clone(),
        });
        let block =
            DataBlock::new_from_columns(vec![Int64Type::from_data((1..=32).collect::<Vec<_>>())]);
        let (wb_queue, total_rows) =
            make_window_blocks(vec![block], &DataType::Number(NumberDataType::Int64));
        let view = WindowBlockView::new(&wb_queue, 0, total_rows);

        {
            let mut two_stack = TwoStackWindow::try_create(agg, vec![0])?;
            let mut builder =
                ColumnBuilder::with_capacity(&DataType::Number(NumberDataType::Int64), 32);
            let mut prev_end = RowPtr::new(0, 0);
            for i in 0usize..32 {
                let start = row_ptr_of(&wb_queue, i);
                let end = row_ptr_of(&wb_queue, total_rows);
                two_stack.sync_frame(&view, start, end, prev_end)?;
                two_stack.merge_result(&mut builder)?;
                prev_end = end;
            }
            let (front_cap, back_cap) = two_stack.heap_capacities();
            assert!(front_cap > 0 || back_cap > 0);

            two_stack.release();
            assert_eq!(two_stack.heap_capacities(), (0, 0));
        }

        assert_eq!(
            inits.load(Ordering::SeqCst),
            drops.load(Ordering::SeqCst),
            "release + drop must drop every initialized state exactly once"
        );
        Ok(())
    }
}
