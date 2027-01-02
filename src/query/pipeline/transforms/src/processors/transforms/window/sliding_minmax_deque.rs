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

//! Zero-copy O(1)-amortized monotonic deque for sliding-window `MIN`/`MAX`
//! (and `MIN_IF`/`MAX_IF`) over arbitrary totally-preordered types.
//!
//! Instead of cloning winning values into per-suffix aggregate states (which
//! would amplify memory to O(W * L) for variable-width values such as `String`
//! or `Binary`), the deque stores only `RowPtr` handles referencing rows
//! already pinned in `TransformWindow::blocks`.
//!
//! Only strictly better right-hand elements pop older entries from the back;
//! equal values are never popped, preserving exact leftmost tie-breaking
//! (e.g. `TimestampTz` offsets, `Interval` representations, signed zero in
//! `MIN_IF`/`MAX_IF`).

use std::cmp::Ordering;
use std::collections::VecDeque;

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::aggregate::aggregate_function::AggregateCallRef;
use databend_common_expression::types::DataType;

use super::transform_window::RowPtr;
use super::transform_window::WindowBlock;
use super::transform_window::WindowBlockView;

/// Returns whether `dt` has a total preorder under `ScalarRef::partial_cmp`
/// (i.e. transitive, and never returns `None` for two non-null values of `dt`),
/// matching `MinMaxAnyState::add` semantics.
fn is_total_preorder(dt: &DataType) -> bool {
    match dt.remove_nullable() {
        DataType::Boolean
        | DataType::Number(_)
        | DataType::Decimal(_)
        | DataType::String
        | DataType::Binary
        | DataType::Date
        | DataType::Timestamp
        | DataType::TimestampTz
        | DataType::TimestampNtz
        | DataType::Interval
        | DataType::EmptyArray
        | DataType::EmptyMap
        | DataType::Geography
        | DataType::Vector(_) => true,
        DataType::Array(inner) | DataType::Map(inner) => is_total_preorder(&inner),
        DataType::Tuple(fields) => fields.iter().all(is_total_preorder),
        _ => false,
    }
}

#[inline(always)]
fn is_strictly_better(is_max: bool, candidate: &ScalarRef<'_>, current: &ScalarRef<'_>) -> bool {
    if is_max {
        matches!(current.partial_cmp(candidate), Some(Ordering::Less))
    } else {
        matches!(current.partial_cmp(candidate), Some(Ordering::Greater))
    }
}

#[inline(always)]
fn is_all_null_entry(entry: &BlockEntry) -> bool {
    matches!(
        entry,
        BlockEntry::Const(Scalar::Null, _, _) | BlockEntry::Column(Column::Null { .. })
    )
}

/// Zero-copy monotonic-deque evaluator for sliding `MIN`/`MAX` and `MIN_IF`/`MAX_IF`.
pub(super) struct MinMaxDequeWindow {
    arg: usize,
    cond_arg: Option<usize>,
    is_max: bool,
    return_type: DataType,
    deque: VecDeque<RowPtr>,
}

impl MinMaxDequeWindow {
    pub(super) fn try_create(agg: &AggregateCallRef, args: &[usize]) -> Option<Self> {
        let sig = agg.signature();
        if sig.distinct || !sig.params.is_empty() || !sig.order_by.is_empty() {
            return None;
        }

        let name = sig.name.to_ascii_lowercase();
        let (is_max, has_if) = match name.as_str() {
            "min" => (false, false),
            "max" => (true, false),
            "min_if" => (false, true),
            "max_if" => (true, true),
            _ => return None,
        };

        let cond_arg = if has_if {
            if sig.args_type.len() != 2 || args.len() != 2 {
                return None;
            }
            if !is_total_preorder(&sig.args_type[0])
                || sig.args_type[1].remove_nullable() != DataType::Boolean
            {
                return None;
            }
            Some(args[1])
        } else {
            if sig.args_type.len() != 1 || args.len() != 1 {
                return None;
            }
            if !is_total_preorder(&sig.args_type[0]) {
                return None;
            }
            None
        };

        Some(Self {
            arg: args[0],
            cond_arg,
            is_max,
            return_type: sig.return_type.clone(),
            deque: VecDeque::new(),
        })
    }

    #[inline]
    pub(super) fn return_type(&self) -> DataType {
        self.return_type.clone()
    }

    #[inline]
    pub(super) fn reset(&mut self) {
        self.deque.clear();
    }

    #[inline]
    pub(super) fn release(&mut self) {
        self.deque = VecDeque::new();
    }

    #[cfg(test)]
    pub(super) fn deque_len_and_capacity(&self) -> (usize, usize) {
        (self.deque.len(), self.deque.capacity())
    }

    fn push_range(&mut self, blocks: &WindowBlockView<'_>, start: RowPtr, end: RowPtr) {
        let arg = self.arg;
        let cond_arg = self.cond_arg;
        let is_max = self.is_max;
        let deque = &mut self.deque;

        for (block_idx, data, range) in blocks.ranges(start, end) {
            let val_entry = data.get_by_offset(arg);
            if is_all_null_entry(val_entry) {
                continue;
            }

            let cond_entry = match cond_arg {
                None => None,
                Some(cond_col) => {
                    let entry = data.get_by_offset(cond_col);
                    match entry {
                        BlockEntry::Const(Scalar::Boolean(false) | Scalar::Null, _, _)
                        | BlockEntry::Column(Column::Null { .. }) => continue,
                        BlockEntry::Const(Scalar::Boolean(true), _, _) => None,
                        other => Some(other),
                    }
                }
            };

            for row in range {
                if let Some(cond) = cond_entry
                    && !matches!(cond.index(row), Some(ScalarRef::Boolean(true)))
                {
                    continue;
                }

                let Some(val) = val_entry.index(row) else {
                    continue;
                };
                if matches!(val, ScalarRef::Null) {
                    continue;
                }

                while let Some(&back_ptr) = deque.back() {
                    let back_val = if back_ptr.block == block_idx {
                        val_entry.index(back_ptr.row).unwrap()
                    } else {
                        blocks
                            .block(back_ptr.block)
                            .get_by_offset(arg)
                            .index(back_ptr.row)
                            .unwrap()
                    };
                    if is_strictly_better(is_max, &val, &back_val) {
                        deque.pop_back();
                    } else {
                        break;
                    }
                }
                deque.push_back(RowPtr::new(block_idx, row));
            }
        }
    }

    pub(super) fn sync_frame(
        &mut self,
        blocks: &WindowBlockView<'_>,
        frame_start: RowPtr,
        frame_end: RowPtr,
        prev_frame_end: RowPtr,
    ) -> Result<()> {
        debug_assert!(frame_start <= frame_end);
        if frame_start == frame_end {
            self.deque.clear();
            return Ok(());
        }

        while let Some(&ptr) = self.deque.front() {
            if ptr < frame_start {
                self.deque.pop_front();
            } else {
                break;
            }
        }

        let push_start = prev_frame_end.max(frame_start);
        if push_start < frame_end {
            self.push_range(blocks, push_start, frame_end);
        }
        Ok(())
    }

    #[inline]
    pub(super) fn emit_result(
        &self,
        blocks: &mut VecDeque<WindowBlock>,
        first_block: usize,
        cur_idx: usize,
    ) {
        let Some(&ptr) = self.deque.front() else {
            blocks[cur_idx].builder.push(ScalarRef::Null);
            return;
        };

        let arg = self.arg;
        let win_idx = ptr.block - first_block;
        if win_idx == cur_idx {
            let wb = &mut blocks[cur_idx];
            let val = wb.block.get_by_offset(arg).index(ptr.row).unwrap();
            wb.builder.push(val);
        } else {
            let mut pair = blocks.range_mut(win_idx.min(cur_idx)..=win_idx.max(cur_idx));
            let first = pair.next().unwrap();
            let last = pair.next_back().unwrap();
            let (win_block, cur_block) = if win_idx < cur_idx {
                (&*first, last)
            } else {
                (&*last, first)
            };
            let val = win_block.block.get_by_offset(arg).index(ptr.row).unwrap();
            cur_block.builder.push(val);
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::bitmap::MutableBitmap;
    use databend_common_column::types::months_days_micros;
    use databend_common_column::types::timestamp_tz;
    use databend_common_exception::Result;
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::aggregate::aggregate_function::AggregateCallRef;
    use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::IntervalType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::TimestampTzType;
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

        let mut deque = MinMaxDequeWindow::try_create(&agg, &args).expect("deque eligible");
        let mut actual_builder = ColumnBuilder::with_capacity(&ret_ty, frames.len());
        let mut prev_end = RowPtr::new(0, 0);

        for &(l, r) in frames {
            let start = row_ptr_of(&wb_queue, l);
            let end = row_ptr_of(&wb_queue, r);
            deque.sync_frame(&view, start, end, prev_end)?;
            match deque.deque.front() {
                None => actual_builder.push(ScalarRef::Null),
                Some(&ptr) => {
                    let val = view
                        .block(ptr.block)
                        .get_by_offset(deque.arg)
                        .index(ptr.row)
                        .unwrap();
                    actual_builder.push(val);
                }
            }
            prev_end = end;
        }

        let actual = actual_builder.build();
        let expected = brute_force_frames(agg, args, &wb_queue, total_rows, frames)?;
        assert!(
            actual.same_stored_values(&expected).iter().all(|eq| eq),
            "MinMaxDeque output mismatch (including stored representations)"
        );
        Ok(actual)
    }

    #[test]
    fn test_minmax_deque_large_string_no_duplication() -> Result<()> {
        // 1025 rows: row 0 = "0", rows 1..1023 = "z", row 1023 = repeat('a', 65536), row 1024 = "0".
        // Frame: ROWS BETWEEN 1023 PRECEDING AND CURRENT ROW.
        // Deque stores only `RowPtr` handles — zero copies of the 64 KiB string.
        let big = "a".repeat(65_536);
        let mut rows = Vec::with_capacity(1025);
        rows.push("0".to_string());
        for _ in 1..1023 {
            rows.push("z".to_string());
        }
        rows.push(big);
        rows.push("0".to_string());

        let block = DataBlock::new_from_columns(vec![StringType::from_data(rows)]);
        let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "min",
            params: &[],
            args_type: &[DataType::String],
            distinct: false,
            order_by: &[],
        })?;
        let ret_ty = agg.signature().return_type.clone();
        let (wb_queue, total_rows) = make_window_blocks(vec![block], &ret_ty);
        let view = WindowBlockView::new(&wb_queue, 0, total_rows);

        let mut deque = MinMaxDequeWindow::try_create(&agg, &[0]).unwrap();
        let mut prev_end = RowPtr::new(0, 0);
        for i in 0usize..1025 {
            let start = row_ptr_of(&wb_queue, i.saturating_sub(1023));
            let end = row_ptr_of(&wb_queue, i + 1);
            deque.sync_frame(&view, start, end, prev_end)?;
            let winner = *deque.deque.front().unwrap();
            let val = view
                .block(winner.block)
                .get_by_offset(0)
                .index(winner.row)
                .unwrap();
            assert_eq!(val, ScalarRef::String("0"));
            if i == 1023 {
                assert_eq!(deque.deque_len_and_capacity().0, 2);
            }
            if i == 1024 {
                assert_eq!(deque.deque_len_and_capacity().0, 1);
            }
            prev_end = end;
        }
        deque.release();
        assert_eq!(deque.deque_len_and_capacity(), (0, 0));
        Ok(())
    }

    #[test]
    fn test_minmax_deque_cross_block_emit_wrapped_ring() -> Result<()> {
        // Force the underlying VecDeque<WindowBlock> ring buffer to wrap around
        // and verify `emit_result` across both win_idx < cur_idx and win_idx > cur_idx.
        let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "min",
            params: &[],
            args_type: &[DataType::String],
            distinct: false,
            order_by: &[],
        })?;
        let ret_ty = agg.signature().return_type.clone();
        let mut queue = VecDeque::with_capacity(4);
        let make_wb = |s: &str, start_row: usize| WindowBlock {
            block: DataBlock::new(
                vec![BlockEntry::Const(
                    Scalar::String(s.to_string()),
                    DataType::String,
                    1,
                )],
                1,
            ),
            builder: ColumnBuilder::with_capacity(&ret_ty, 2),
            start_row_index: start_row,
        };
        // Push and pop 3 times so head wraps inside the 4-slot VecDeque.
        for i in 0..3 {
            queue.push_back(make_wb("pad", i));
            queue.pop_front();
        }
        let first_block = 3;
        queue.push_back(make_wb("alpha", 3));
        queue.push_back(make_wb("omega", 4));
        queue.push_back(make_wb("beta", 5));
        assert!(
            !queue.as_slices().1.is_empty(),
            "VecDeque should be wrapped"
        );

        let mut deque = MinMaxDequeWindow::try_create(&agg, &[0]).unwrap();
        // Winner at block 3 ("alpha"), emit into cur_idx = 2 (block 5, win_idx < cur_idx).
        deque.deque.push_back(RowPtr::new(3, 0));
        deque.emit_result(&mut queue, first_block, 2);
        // Winner at block 5 ("beta"), emit into cur_idx = 0 (block 3, win_idx > cur_idx).
        deque.deque.clear();
        deque.deque.push_back(RowPtr::new(5, 0));
        deque.emit_result(&mut queue, first_block, 0);
        // Same-block winner (block 4 -> cur_idx = 1).
        deque.deque.clear();
        deque.deque.push_back(RowPtr::new(4, 0));
        deque.emit_result(&mut queue, first_block, 1);

        assert_eq!(
            queue[2].builder.clone().build().index(0),
            Some(ScalarRef::String("alpha"))
        );
        assert_eq!(
            queue[0].builder.clone().build().index(0),
            Some(ScalarRef::String("beta"))
        );
        assert_eq!(
            queue[1].builder.clone().build().index(0),
            Some(ScalarRef::String("omega"))
        );
        Ok(())
    }

    #[test]
    fn test_minmax_deque_preserves_leftmost_ties() -> Result<()> {
        let suffix_frames = [(0, 3), (1, 3), (2, 3)];

        // 1. TIMESTAMP_TZ: same UTC instant with offsets +0000, +0100, +0200.
        let tz0 = timestamp_tz::new(1_704_067_200_000_000, 0);
        let tz1 = timestamp_tz::new(1_704_067_200_000_000, 3600);
        let tz2 = timestamp_tz::new(1_704_067_200_000_000, 7200);
        let tz_block =
            DataBlock::new_from_columns(vec![TimestampTzType::from_data(vec![tz0, tz1, tz2])]);
        for name in ["min", "max"] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name,
                params: &[],
                args_type: &[DataType::TimestampTz],
                distinct: false,
                order_by: &[],
            })?;
            run_differential(agg, vec![0], vec![tz_block.clone()], &suffix_frames)?;
        }

        // 2. INTERVAL: equal duration (1 month == 30 days).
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
            run_differential(agg, vec![0], vec![iv_block.clone()], &suffix_frames)?;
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
            run_differential(agg, vec![0, 1], vec![f_block.clone()], &suffix_frames)?;
        }
        Ok(())
    }

    #[test]
    fn test_minmax_deque_randomized_string_and_if_and_const_blocks() -> Result<()> {
        let mut rng = StdRng::seed_from_u64(0xdead_beef);
        let n = 180usize;

        let mut blocks = Vec::new();
        let mut offset = 0;
        let sizes = [1, 7, 19, 32, 64, 57];
        for (idx, &sz) in sizes.iter().enumerate() {
            let take = sz.min(n - offset);
            if take == 0 {
                break;
            }
            let str_entry: BlockEntry = match idx {
                1 => BlockEntry::Const(Scalar::Null, DataType::String.wrap_nullable(), take),
                3 => BlockEntry::Const(
                    Scalar::String("const_mid".to_string()),
                    DataType::String.wrap_nullable(),
                    take,
                ),
                _ => {
                    let mut vals = Vec::with_capacity(take);
                    let mut valid = MutableBitmap::with_capacity(take);
                    for _ in 0..take {
                        let ok = rng.gen_range(0..4) != 0;
                        valid.push(ok);
                        vals.push(format!("k_{:02}", rng.gen_range(0..15u32)));
                    }
                    StringType::from_data(vals)
                        .wrap_nullable(Some(valid.into()))
                        .into()
                }
            };
            let cond_entry: BlockEntry = match idx {
                2 => BlockEntry::Const(
                    Scalar::Boolean(false),
                    DataType::Boolean.wrap_nullable(),
                    take,
                ),
                4 => BlockEntry::Const(
                    Scalar::Boolean(true),
                    DataType::Boolean.wrap_nullable(),
                    take,
                ),
                _ => {
                    let mut bits = Vec::with_capacity(take);
                    let mut valid = MutableBitmap::with_capacity(take);
                    for _ in 0..take {
                        valid.push(rng.gen_range(0..5) != 0);
                        bits.push(rng.gen_bool(0.6));
                    }
                    BooleanType::from_data(bits)
                        .wrap_nullable(Some(valid.into()))
                        .into()
                }
            };
            blocks.push(DataBlock::new(vec![str_entry, cond_entry], take));
            offset += take;
        }

        let mut frames = Vec::with_capacity(140);
        let (mut l, mut r) = (0usize, 0usize);
        for step in 0..140 {
            match step % 11 {
                0 => {}
                1 => {
                    l = (r + rng.gen_range(0..4)).min(n);
                    r = (l + rng.gen_range(0..30)).min(n);
                }
                2 => l = r,
                _ => {
                    l = (l + rng.gen_range(0..4)).min(n);
                    r = r.max(l);
                    r = (r + rng.gen_range(0..6)).min(n);
                }
            }
            frames.push((l, r));
        }

        let nullable_str = DataType::String.wrap_nullable();
        let nullable_bool = DataType::Boolean.wrap_nullable();
        for (name, args_type, arg_offsets) in [
            ("min", vec![nullable_str.clone()], vec![0]),
            ("max", vec![nullable_str.clone()], vec![0]),
            (
                "min_if",
                vec![nullable_str.clone(), nullable_bool.clone()],
                vec![0, 1],
            ),
            ("max_if", vec![nullable_str, nullable_bool], vec![0, 1]),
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
        Ok(())
    }
}
