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

mod frame_bound;
mod sliding_minmax_deque;
mod sliding_rmq;
mod sliding_two_stack;
mod transform_window;
mod window_function;

pub use frame_bound::FrameBound;
pub use transform_window::TransformWindow;
pub use transform_window::WindowSortDesc;
pub use window_function::WindowFunctionInfo;

#[cfg(test)]
pub(super) mod tests {
    use std::collections::VecDeque;

    use databend_common_exception::Result;
    use databend_common_expression::Column;
    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::DataBlock;
    use databend_common_expression::aggregate::aggregate_function::AggregateCallRef;
    use databend_common_expression::types::DataType;

    use super::transform_window::RowPtr;
    use super::transform_window::WindowBlock;
    use super::transform_window::WindowBlockView;
    use super::window_function::WindowFuncAggImpl;

    pub(super) fn make_window_blocks(
        blocks: Vec<DataBlock>,
        ret_ty: &DataType,
    ) -> (VecDeque<WindowBlock>, usize) {
        let mut start = 0;
        let mut queue = VecDeque::with_capacity(blocks.len());
        for block in blocks {
            let n = block.num_rows();
            queue.push_back(WindowBlock {
                builder: ColumnBuilder::with_capacity(ret_ty, n),
                block,
                start_row_index: start,
            });
            start += n;
        }
        (queue, start)
    }

    pub(super) fn row_ptr_of(queue: &VecDeque<WindowBlock>, global_idx: usize) -> RowPtr {
        for (b, wb) in queue.iter().enumerate() {
            let end = wb.start_row_index + wb.block.num_rows();
            if global_idx < end {
                return RowPtr::new(b, global_idx - wb.start_row_index);
            }
        }
        RowPtr::new(queue.len(), 0)
    }

    pub(super) fn brute_force_frames(
        agg: AggregateCallRef,
        args: Vec<usize>,
        queue: &VecDeque<WindowBlock>,
        total_rows: usize,
        frames: &[(usize, usize)],
    ) -> Result<Column> {
        let ret_ty = agg.signature().return_type.clone();
        let view = WindowBlockView::new(queue, 0, total_rows);
        let single = WindowFuncAggImpl::try_create(agg, args)?;
        let mut builder = ColumnBuilder::with_capacity(&ret_ty, frames.len());
        for &(l, r) in frames {
            let start = row_ptr_of(queue, l);
            let end = row_ptr_of(queue, r);
            single.reset();
            for (_, data, range) in view.ranges(start, end) {
                let cols = single.arg_columns(data);
                for row in range {
                    single.accumulate_row(cols, row)?;
                }
            }
            single.merge_result(&mut builder)?;
        }
        Ok(builder.build())
    }
}
