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
//! order-independent, bitwise-copyable (POD) `AggregateCall`s that support
//! partial state merging.
//!
//! The active window `[window_start, window_end)` is partitioned at `split` into:
//! - `front`: suffix aggregates `[i, split)` for `i in window_start..split`, stored
//!   bottom-to-top so `front.top()` holds `[window_start, split)`.
//! - `back`: running aggregate state over `[split, window_end)` (empty iff
//!   `split == window_end`).
//!
//! Advancing `frame_start` pops from `front` in O(1); when `frame_start > split`,
//! the surviving back suffix `[frame_start, prev_frame_end)` is scanned in
//! reverse directly from `TransformWindow::blocks` into `front` and `back` is
//! reset BEFORE pushing new rows `[prev_frame_end, frame_end)`. Every row is
//! accumulated at most twice and both stacks contain only rows from the current
//! active window, avoiding subtracting evicted rows as the window slides. Note
//! that IEEE-754 floating-point sums and statistical state merges remain
//! evaluation-order sensitive (similar to parallel `GROUP BY`), so extreme
//! `Float64` inputs may differ in rounding, cancellation, or overflow boundaries
//! from a left-to-right per-frame scan.

use std::alloc::Layout;
use std::alloc::alloc;
use std::alloc::dealloc;
use std::alloc::handle_alloc_error;
use std::alloc::realloc;
use std::ptr::NonNull;

use databend_common_exception::ErrorCode;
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

/// Returns whether `agg` is order-independent, has a bitwise-copyable POD state
/// (no manual drop), and is safe to execute via two-stack partial state merging
/// (`merge_states` does not consume `rhs`).
pub(super) fn is_eligible_for_two_stack(agg: &AggregateCallRef) -> bool {
    let sig = agg.signature();
    if sig.distinct
        || !sig.params.is_empty()
        || !sig.order_by.is_empty()
        || agg.state().need_manual_drop()
    {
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
    // `min`/`max` use `BitmaskRmq` or zero-copy `MinMaxDeque` to avoid cloning
    // variable-width values per suffix slot. `skewness`/`skew`/`kurtosis` use
    // uncentered raw-moment sums that suffer catastrophic cancellation under
    // split/merge on constant inputs, so they stay on the per-frame scan path.
    matches!(
        base,
        "count"
            | "sum"
            | "sum0"
            | "sum_zero"
            | "avg"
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
    )
}

/// Contiguous, properly-aligned buffer of bitwise-copyable (POD) aggregate
/// states supporting zero-sized states (`stride == 0`) and reusable capacity
/// across partitions.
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

    #[inline(always)]
    fn pop_n(&mut self, n: usize) {
        assert!(n <= self.len, "pop_n underflow: {n} > {}", self.len);
        self.len -= n;
    }

    #[inline(always)]
    fn clear(&mut self) {
        self.len = 0;
    }

    fn release(&mut self) {
        self.len = 0;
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

    /// Copies the bytes of POD slot `src_idx` into slot `dst_idx`.
    #[inline(always)]
    unsafe fn copy_pod_slot(&self, src_idx: usize, dst_idx: usize) {
        debug_assert_ne!(src_idx, dst_idx);
        if self.stride > 0 {
            let src = unsafe { self.ptr.as_ptr().add(src_idx * self.stride) };
            let dst = unsafe { self.ptr.as_ptr().add(dst_idx * self.stride) };
            unsafe { std::ptr::copy_nonoverlapping(src, dst, self.stride) };
        }
    }

    /// Copies the bytes of POD slot `src_idx` into an external buffer pointer.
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
        self.release();
    }
}

/// Fixed 2-slot aligned storage for `back` and `scratch` POD aggregate states.
struct FixedStates {
    ptr: NonNull<u8>,
    stride: usize,
    align: usize,
}

impl FixedStates {
    const BACK: usize = 0;
    const SCRATCH: usize = 1;
    const COUNT: usize = 2;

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

/// Generic two-stack sliding window aggregator for POD associative aggregates.
pub(super) struct TwoStackWindow {
    agg: AggregateCallRef,
    loc: Box<[AggrStateLoc]>,
    args: Vec<usize>,

    front: AlignedStateVec,
    fixed: FixedStates,
    scratch_valid: bool,

    /// Active window global index range `[window_start, window_end)`, split at `split`.
    /// `back` is empty iff `split == window_end` (in which case `FixedStates::BACK`
    /// holds a freshly initialized empty state).
    window_start: usize,
    split: usize,
    window_end: usize,
}

unsafe impl Send for TwoStackWindow {}

impl TwoStackWindow {
    pub(super) fn try_create(agg: AggregateCallRef, args: Vec<usize>) -> Result<Self> {
        debug_assert!(
            !agg.state().need_manual_drop(),
            "TwoStackWindow only accepts bitwise-copyable POD aggregate states"
        );
        let mut states_layout = get_states_layout(std::slice::from_ref(&agg))?;
        let layout = states_layout.layout;
        let loc = states_layout.states_loc.pop().unwrap();

        let fixed = FixedStates::new(layout);
        let front = AlignedStateVec::new(layout);

        let this = Self {
            agg,
            loc,
            args,
            front,
            fixed,
            scratch_valid: false,
            window_start: 0,
            split: 0,
            window_end: 0,
        };
        this.init_back_state();
        Ok(this)
    }

    #[inline]
    pub(super) fn return_type(&self) -> DataType {
        self.agg.signature().return_type.clone()
    }

    #[inline(always)]
    fn init_back_state(&self) {
        self.agg.init_state(AggrState::new(
            self.fixed.addr(FixedStates::BACK),
            &self.loc,
        ));
    }

    #[inline]
    pub(super) fn reset(&mut self) {
        self.front.clear();
        if self.split < self.window_end {
            self.init_back_state();
        }
        self.scratch_valid = false;
        self.window_start = 0;
        self.split = 0;
        self.window_end = 0;
    }

    pub(super) fn release(&mut self) {
        self.front.release();
        self.init_back_state();
        self.scratch_valid = false;
        self.window_start = 0;
        self.split = 0;
        self.window_end = 0;
    }

    #[cfg(test)]
    pub(super) fn heap_capacity(&self) -> usize {
        if self.front.stride == 0 {
            0
        } else {
            self.front.cap
        }
    }

    fn push_back_range(
        &mut self,
        blocks: &WindowBlockView<'_>,
        start: RowPtr,
        end: RowPtr,
    ) -> Result<()> {
        let back_addr = self.fixed.addr(FixedStates::BACK);
        let agg = &self.agg;
        let loc = &self.loc;
        let args = &self.args;

        for (_, data, range) in blocks.ranges(start, end) {
            let cols = ProjectedBlock::project(args, data);
            for row in range {
                agg.accumulate_row(AggrState::new(back_addr, loc), cols, row)?;
            }
        }
        Ok(())
    }

    fn rebalance_back_into_front(
        &mut self,
        blocks: &WindowBlockView<'_>,
        start: RowPtr,
        end: RowPtr,
        keep_count: usize,
    ) -> Result<()> {
        debug_assert!(self.front.is_empty());
        debug_assert!(keep_count > 0);

        self.front.reserve_total(keep_count);

        for (_, data, range) in blocks.ranges(start, end).rev() {
            let cols = ProjectedBlock::project(&self.args, data);
            for row in range.rev() {
                let slot_idx = self.front.len();
                let slot_addr = self.front.addr_at(slot_idx);
                if slot_idx == 0 {
                    self.agg.init_state(AggrState::new(slot_addr, &self.loc));
                } else {
                    unsafe {
                        self.front.copy_pod_slot(slot_idx - 1, slot_idx);
                    }
                }
                self.front.len = slot_idx + 1;
                self.agg
                    .accumulate_row(AggrState::new(slot_addr, &self.loc), cols, row)?;
            }
        }

        debug_assert_eq!(self.front.len(), keep_count);
        self.init_back_state();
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
        if start_idx > end_idx || start_idx < self.window_start || end_idx < self.window_end {
            return Err(ErrorCode::Internal(format!(
                "TwoStackWindow frame bounds must be valid and monotonic: prev=[{}, {}), cur=[{}, {})",
                self.window_start, self.window_end, start_idx, end_idx
            )));
        }

        // Identical frame (e.g. RANGE peer group): keep current stacks and cached scratch.
        if start_idx == self.window_start && end_idx == self.window_end {
            return Ok(());
        }
        self.scratch_valid = false;

        if start_idx == end_idx {
            self.front.clear();
            if self.split < self.window_end {
                self.init_back_state();
            }
            self.window_start = start_idx;
            self.split = start_idx;
            self.window_end = end_idx;
            return Ok(());
        }

        if self.window_start == self.window_end || start_idx >= self.window_end {
            // Fresh start or disjoint jump.
            self.front.clear();
            if self.split < self.window_end {
                self.init_back_state();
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
        let prev_end_idx = blocks.row_index(prev_frame_end);
        if prev_end_idx != self.window_end {
            return Err(ErrorCode::Internal(format!(
                "TwoStackWindow prev_frame_end mismatch: expected {}, got {}",
                self.window_end, prev_end_idx
            )));
        }

        if start_idx <= self.split {
            let pop_count = start_idx - self.window_start;
            if pop_count > 0 {
                self.front.pop_n(pop_count);
                self.window_start = start_idx;
            }
        } else {
            self.front.clear();
            let keep_count = self.window_end - start_idx;
            self.rebalance_back_into_front(blocks, frame_start, prev_frame_end, keep_count)?;
            self.window_start = start_idx;
            self.split = self.window_end;
        }

        if end_idx > self.window_end {
            self.push_back_range(blocks, prev_frame_end, frame_end)?;
            self.window_end = end_idx;
        }

        debug_assert_eq!(self.front.len(), self.split - self.window_start);
        Ok(())
    }

    #[inline]
    pub(super) fn merge_result(&mut self, builder: &mut ColumnBuilder) -> Result<()> {
        // Covers both empty frames (where `BACK` is freshly initialized) and
        // non-empty frames whose active rows all reside in `BACK`.
        if self.front.is_empty() {
            return self.agg.merge_result_read_only(
                AggrState::new(self.fixed.addr(FixedStates::BACK), &self.loc),
                builder,
            );
        }

        if self.split == self.window_end {
            return self
                .agg
                .merge_result_read_only(AggrState::new(self.front.top_addr(), &self.loc), builder);
        }

        if !self.scratch_valid {
            let scratch_addr = self.fixed.addr(FixedStates::SCRATCH);
            let back_addr = self.fixed.addr(FixedStates::BACK);
            unsafe {
                self.front.copy_pod_slot_to(
                    self.front.len() - 1,
                    self.fixed.raw_ptr(FixedStates::SCRATCH),
                );
            }
            self.agg.merge_states(
                AggrState::new(scratch_addr, &self.loc),
                AggrState::new(back_addr, &self.loc),
            )?;
            self.scratch_valid = true;
        }

        self.agg.merge_result_read_only(
            AggrState::new(self.fixed.addr(FixedStates::SCRATCH), &self.loc),
            builder,
        )
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::bitmap::MutableBitmap;
    use databend_common_exception::ErrorCode;
    use databend_common_exception::Result;
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::UInt64Type;
    use databend_common_expression::types::number::F64;
    use databend_common_functions::aggregates::AGGR_REGISTRY;
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;
    use crate::processors::transforms::window::tests::brute_force_frames;
    use crate::processors::transforms::window::tests::make_window_blocks;
    use crate::processors::transforms::window::tests::row_ptr_of;

    fn run_differential(
        agg: AggregateCallRef,
        args: Vec<usize>,
        blocks: Vec<DataBlock>,
        frames: &[(usize, usize)],
    ) -> Result<Column> {
        let ret_ty = agg.signature().return_type.clone();
        let (wb_queue, total_rows) = make_window_blocks(blocks, &ret_ty);
        let view = WindowBlockView::new(&wb_queue, 0, total_rows);

        let mut two_stack = TwoStackWindow::try_create(agg.clone(), args.clone())?;
        let mut actual_builder = ColumnBuilder::with_capacity(&ret_ty, frames.len());
        let mut prev_end = RowPtr::new(0, 0);

        for &(l, r) in frames {
            let start = row_ptr_of(&wb_queue, l);
            let end = row_ptr_of(&wb_queue, r);
            two_stack.sync_frame(&view, start, end, prev_end)?;
            two_stack.merge_result(&mut actual_builder)?;
            prev_end = end;
        }

        let actual = actual_builder.build();
        let expected = brute_force_frames(agg, args, &wb_queue, total_rows, frames)?;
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
            ("bool_and", vec![bool_ty.clone()]),
            ("bool_or", vec![bool_ty.clone()]),
            ("stddev_pop", vec![int_ty.clone()]),
            ("stddev_samp", vec![int_ty.clone()]),
            ("var_pop", vec![int_ty.clone()]),
            ("var_samp", vec![int_ty.clone()]),
            ("covar_pop", vec![int_ty.clone(), int_ty.clone()]),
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
            ("min", vec![DataType::String], false),
            ("max", vec![DataType::String], false),
            ("min_if", vec![DataType::String, bool_ty.clone()], false),
            ("skewness", vec![int_ty.clone()], false),
            ("skew", vec![int_ty.clone()], false),
            ("skewness_if", vec![int_ty.clone(), bool_ty.clone()], false),
            ("kurtosis", vec![int_ty.clone()], false),
            ("kurtosis_if", vec![int_ty.clone(), bool_ty.clone()], false),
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
    fn test_two_stack_differential_exact_and_if() -> Result<()> {
        let mut rng = StdRng::seed_from_u64(0xbeef_cafe);
        let n = 180;
        let block_sizes = [1, 3, 7, 16, 40, 113];
        let mut ints = Vec::with_capacity(n);
        let mut uints = Vec::with_capacity(n);
        let mut int_validity = MutableBitmap::with_capacity(n);
        let mut bools = Vec::with_capacity(n);
        let mut conds = Vec::with_capacity(n);
        for _ in 0..n {
            int_validity.push(rng.gen_range(0..4) != 0);
            ints.push(rng.gen_range(-100..100));
            uints.push(rng.gen_range(0..100u64));
            bools.push(rng.gen_bool(0.5));
            conds.push(rng.gen_bool(0.6));
        }

        let mut blocks = Vec::new();
        let mut offset = 0;
        for &sz in &block_sizes {
            let take = sz.min(n - offset);
            if take == 0 {
                break;
            }
            let mut val_bm = MutableBitmap::with_capacity(take);
            for i in offset..offset + take {
                val_bm.push(int_validity.get(i));
            }
            let c_int = Int64Type::from_data(ints[offset..offset + take].to_vec())
                .wrap_nullable(Some(val_bm.clone().into()));
            let c_bool = BooleanType::from_data(bools[offset..offset + take].to_vec());
            let c_cond = BooleanType::from_data(conds[offset..offset + take].to_vec());
            let c_uint = UInt64Type::from_data(uints[offset..offset + take].to_vec())
                .wrap_nullable(Some(val_bm.into()));
            blocks.push(DataBlock::new_from_columns(vec![
                c_int, c_bool, c_cond, c_uint,
            ]));
            offset += take;
        }

        // Monotonic frames covering overlaps, peer-group repeats, empty frames, and disjoint jumps.
        let mut frames = Vec::with_capacity(140);
        let (mut l, mut r) = (0usize, 0usize);
        for step in 0..140 {
            match step % 12 {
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
            ("sum0", vec![nullable_u64], vec![3]),
            (
                "sum_if",
                vec![nullable_i64.clone(), DataType::Boolean],
                vec![0, 2],
            ),
            ("bool_and", vec![DataType::Boolean], vec![1]),
            ("bool_or", vec![DataType::Boolean], vec![1]),
            (
                "bool_and_if",
                vec![DataType::Boolean, DataType::Boolean],
                vec![1, 2],
            ),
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
        let out = run_differential(agg, vec![0], vec![block], &[(0, 2), (1, 3)])?;
        assert_eq!(
            out.index(1).unwrap().as_number().unwrap().as_float64(),
            Some(&F64::from(3.0))
        );
        Ok(())
    }

    #[test]
    fn test_two_stack_excludes_checked_overflow_decimal_and_interval() -> Result<()> {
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
            ("min", vec![dec18.clone()], false),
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
        let frames = [(0, 1), (0, 2), (0, 3), (0, 4), (1, 5)];
        let out = run_differential(agg, vec![0, 0], vec![block], &frames)?;
        let last = out.index(4).unwrap();
        let val = last.as_number().unwrap().as_float64().unwrap();
        assert_eq!(*val, F64::from(0.0));
        Ok(())
    }

    #[test]
    fn test_two_stack_moments_avoid_premature_merge_overflow() -> Result<()> {
        let block = DataBlock::new_from_columns(vec![Float64Type::from_data(vec![
            F64::from(0.0),
            F64::from(-7e153),
            F64::from(7e153),
        ])]);
        let f64_ty = DataType::Number(NumberDataType::Float64);
        let frames = [(0, 1), (0, 2), (1, 3)];

        for (name, args_type, offsets, expected_last) in [
            ("var_pop", vec![f64_ty.clone()], vec![0], 4.9e307_f64),
            ("stddev_pop", vec![f64_ty.clone()], vec![0], 7e153_f64),
            (
                "covar_pop",
                vec![f64_ty.clone(), f64_ty.clone()],
                vec![0, 0],
                4.9e307_f64,
            ),
        ] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: &args_type,
                distinct: false,
                order_by: &[],
            })?;
            let out = run_differential(agg, offsets, vec![block.clone()], &frames)?;
            let last = *out
                .index(2)
                .unwrap()
                .as_number()
                .unwrap()
                .as_float64()
                .unwrap();
            assert!(last.is_finite(), "{name} should stay finite, got {last:?}");
            assert!(
                (*last - expected_last).abs() / expected_last < 1e-12,
                "{name} expected ~{expected_last}, got {last:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_two_stack_signed_int64_sum_avg_no_debug_overflow_panic() -> Result<()> {
        let block = DataBlock::new_from_columns(vec![Int64Type::from_data(vec![
            0,
            -i64::MAX,
            i64::MAX,
            i64::MAX,
            -i64::MAX,
        ])]);
        let i64_ty = DataType::Number(NumberDataType::Int64);
        let frames = [(0, 1), (0, 2), (0, 3), (0, 4), (1, 5)];

        let sum_agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: std::slice::from_ref(&i64_ty),
            distinct: false,
            order_by: &[],
        })?;
        let sum_out = run_differential(sum_agg, vec![0], vec![block.clone()], &frames)?;
        assert_eq!(
            sum_out.index(4).unwrap().as_number().unwrap().as_int64(),
            Some(&0)
        );

        let avg_agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "avg",
            params: &[],
            args_type: &[i64_ty],
            distinct: false,
            order_by: &[],
        })?;
        let avg_out = run_differential(avg_agg, vec![0], vec![block], &frames)?;
        assert_eq!(
            avg_out.index(4).unwrap().as_number().unwrap().as_float64(),
            Some(&F64::from(0.0))
        );
        Ok(())
    }

    #[test]
    fn test_two_stack_constant_double_centered_moments_exact_zero() -> Result<()> {
        let block =
            DataBlock::new_from_columns(vec![Float64Type::from_data(vec![F64::from(123.45); 10])]);
        let f64_ty = DataType::Number(NumberDataType::Float64);
        let frames: Vec<(usize, usize)> =
            (0usize..10).map(|i| (i.saturating_sub(4), i + 1)).collect();

        for (name, args_type, offsets) in [
            ("stddev_pop", vec![f64_ty.clone()], vec![0]),
            ("stddev_samp", vec![f64_ty.clone()], vec![0]),
            ("var_pop", vec![f64_ty.clone()], vec![0]),
            ("var_samp", vec![f64_ty.clone()], vec![0]),
            ("covar_pop", vec![f64_ty.clone(), f64_ty.clone()], vec![
                0, 0,
            ]),
            ("covar_samp", vec![f64_ty.clone(), f64_ty], vec![0, 0]),
        ] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: &args_type,
                distinct: false,
                order_by: &[],
            })?;
            let out = run_differential(agg, offsets, vec![block.clone()], &frames)?;
            for i in 1..10 {
                let val = *out
                    .index(i)
                    .unwrap()
                    .as_number()
                    .unwrap()
                    .as_float64()
                    .unwrap();
                assert_eq!(
                    *val, 0.0,
                    "{name} on constant 123.45 at row {i} must be 0.0"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_two_stack_release_frees_buffers_and_allows_reuse() -> Result<()> {
        let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: &[DataType::Number(NumberDataType::Int64)],
            distinct: false,
            order_by: &[],
        })?;
        let ret_ty = agg.signature().return_type.clone();
        let block =
            DataBlock::new_from_columns(vec![Int64Type::from_data((1..=32).collect::<Vec<_>>())]);
        let (wb_queue, total_rows) = make_window_blocks(vec![block], &ret_ty);
        let view = WindowBlockView::new(&wb_queue, 0, total_rows);

        let mut two_stack = TwoStackWindow::try_create(agg, vec![0])?;
        let mut builder = ColumnBuilder::with_capacity(&ret_ty, 32);
        let mut prev_end = RowPtr::new(0, 0);
        for i in 0usize..32 {
            let start = row_ptr_of(&wb_queue, i);
            let end = row_ptr_of(&wb_queue, total_rows);
            two_stack.sync_frame(&view, start, end, prev_end)?;
            two_stack.merge_result(&mut builder)?;
            prev_end = end;
        }
        assert!(two_stack.heap_capacity() >= 31);

        two_stack.release();
        assert_eq!(two_stack.heap_capacity(), 0);

        // Emitting an empty frame after release must still return NULL safely.
        let mut empty_builder = ColumnBuilder::with_capacity(&ret_ty, 1);
        two_stack.merge_result(&mut empty_builder)?;
        assert_eq!(empty_builder.build().index(0), Some(ScalarRef::Null));
        Ok(())
    }

    #[test]
    fn test_two_stack_covar_finite_delta_overflow_and_non_finite_preservation() -> Result<()> {
        let f64_ty = DataType::Number(NumberDataType::Float64);

        // Both `add_value` delta overflow (`[0, 0, 1e308, -1e308, 0]`) and
        // `merge_state` delta overflow (`[0, 0, 1e308, 1e308, -7e307, -1.2e308]`)
        // across `COVAR_POP` / `COVAR_SAMP` and both argument orders `(x, y)` / `(y, x)`.
        let cases: &[&[f64]] = &[&[0.0, 0.0, 1e308, -1e308, 0.0], &[
            0.0, 0.0, 1e308, 1e308, -7e307, -1.2e308,
        ]];
        for xs in cases {
            let n = xs.len();
            let frames: Vec<(usize, usize)> =
                (0usize..n).map(|i| (i.saturating_sub(3), i + 1)).collect();
            let block = DataBlock::new_from_columns(vec![
                Float64Type::from_data(xs.iter().copied().map(F64::from).collect::<Vec<_>>()),
                Float64Type::from_data(vec![F64::from(1.0); n]),
            ]);
            for name in ["covar_pop", "covar_samp"] {
                for offsets in [vec![0, 1], vec![1, 0]] {
                    let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                        name,
                        params: &[],
                        args_type: &[f64_ty.clone(), f64_ty.clone()],
                        distinct: false,
                        order_by: &[],
                    })?;
                    let out = run_differential(agg, offsets.clone(), vec![block.clone()], &frames)?;
                    let last = *out
                        .index(n - 1)
                        .unwrap()
                        .as_number()
                        .unwrap()
                        .as_float64()
                        .unwrap();
                    assert_eq!(
                        *last, 0.0,
                        "{name} offsets={offsets:?} xs={xs:?} last row must be 0.0"
                    );
                }
            }
        }

        // Genuine Inf / NaN inputs must still yield NaN rather than being masked to 0.
        for non_finite in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            let xs = [0.0, 0.0, non_finite, 0.0, 0.0];
            let frames: Vec<(usize, usize)> =
                (0usize..5).map(|i| (i.saturating_sub(3), i + 1)).collect();
            let block = DataBlock::new_from_columns(vec![
                Float64Type::from_data(xs.iter().copied().map(F64::from).collect::<Vec<_>>()),
                Float64Type::from_data(vec![F64::from(1.0); 5]),
            ]);
            for name in ["covar_pop", "covar_samp"] {
                for offsets in [vec![0, 1], vec![1, 0]] {
                    let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                        name,
                        params: &[],
                        args_type: &[f64_ty.clone(), f64_ty.clone()],
                        distinct: false,
                        order_by: &[],
                    })?;
                    let out = run_differential(agg, offsets, vec![block.clone()], &frames)?;
                    let last = *out
                        .index(4)
                        .unwrap()
                        .as_number()
                        .unwrap()
                        .as_float64()
                        .unwrap();
                    assert!(
                        last.is_nan(),
                        "{name} with {non_finite} must preserve NaN, got {last}"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_two_stack_stddev_extreme_finite_pair_stays_positive_inf() -> Result<()> {
        let f64_ty = DataType::Number(NumberDataType::Float64);
        let block = DataBlock::new_from_columns(vec![Float64Type::from_data(vec![
            F64::from(0.0),
            F64::from(-1e308),
            F64::from(1e308),
        ])]);
        let frames = vec![(0, 1), (0, 2), (1, 3)];
        for name in ["stddev_pop", "var_pop"] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: std::slice::from_ref(&f64_ty),
                distinct: false,
                order_by: &[],
            })?;
            let out = run_differential(agg, vec![0], vec![block.clone()], &frames)?;
            let last = *out
                .index(2)
                .unwrap()
                .as_number()
                .unwrap()
                .as_float64()
                .unwrap();
            assert_eq!(
                *last,
                f64::INFINITY,
                "{name} on [-1e308, 1e308] must be +Inf"
            );
        }
        Ok(())
    }

    #[test]
    fn test_two_stack_sync_frame_rejects_regressing_bounds() -> Result<()> {
        let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: &[DataType::Number(NumberDataType::Int64)],
            distinct: false,
            order_by: &[],
        })?;
        let ret_ty = agg.signature().return_type.clone();
        let block = DataBlock::new_from_columns(vec![Int64Type::from_data(vec![
            1i64, 2, 3, 4, 5, 6, 7, 8,
        ])]);
        let (wb_queue, total_rows) = make_window_blocks(vec![block], &ret_ty);
        let view = WindowBlockView::new(&wb_queue, 0, total_rows);

        let mut ts = TwoStackWindow::try_create(agg, vec![0])?;
        // Advance to [0, 4) then [2, 6) so `front` is populated.
        ts.sync_frame(
            &view,
            row_ptr_of(&wb_queue, 0),
            row_ptr_of(&wb_queue, 4),
            row_ptr_of(&wb_queue, 0),
        )?;
        ts.sync_frame(
            &view,
            row_ptr_of(&wb_queue, 2),
            row_ptr_of(&wb_queue, 6),
            row_ptr_of(&wb_queue, 4),
        )?;
        assert_eq!(ts.front.len(), 2);

        // Regressing start: [2, 6) -> [1, 6)
        let err = ts
            .sync_frame(
                &view,
                row_ptr_of(&wb_queue, 1),
                row_ptr_of(&wb_queue, 6),
                row_ptr_of(&wb_queue, 6),
            )
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::INTERNAL);
        assert!(ts.front.len() <= ts.front.cap);

        // Regressing end: [2, 6) -> [2, 5)
        let err = ts
            .sync_frame(
                &view,
                row_ptr_of(&wb_queue, 2),
                row_ptr_of(&wb_queue, 5),
                row_ptr_of(&wb_queue, 6),
            )
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::INTERNAL);

        // Inverted bounds: [4, 3)
        let err = ts
            .sync_frame(
                &view,
                row_ptr_of(&wb_queue, 4),
                row_ptr_of(&wb_queue, 3),
                row_ptr_of(&wb_queue, 6),
            )
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::INTERNAL);

        // Mismatched prev_frame_end on overlapping slide: [2, 6) -> [3, 7) with stale prev_end=5
        let err = ts
            .sync_frame(
                &view,
                row_ptr_of(&wb_queue, 3),
                row_ptr_of(&wb_queue, 7),
                row_ptr_of(&wb_queue, 5),
            )
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::INTERNAL);

        // Valid advance still works afterward.
        ts.sync_frame(
            &view,
            row_ptr_of(&wb_queue, 3),
            row_ptr_of(&wb_queue, 7),
            row_ptr_of(&wb_queue, 6),
        )?;
        let mut builder = ColumnBuilder::with_capacity(&ret_ty, 1);
        ts.merge_result(&mut builder)?;
        assert_eq!(
            builder
                .build()
                .index(0)
                .unwrap()
                .as_number()
                .unwrap()
                .as_int64(),
            Some(&(4 + 5 + 6 + 7))
        );
        Ok(())
    }
}
