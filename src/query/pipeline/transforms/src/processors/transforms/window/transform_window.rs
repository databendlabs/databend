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

// Some variables and functions are named and designed with reference to ClickHouse.
// - https://github.com/ClickHouse/ClickHouse/blob/master/src/Processors/Transforms/WindowTransform.h
// - https://github.com/ClickHouse/ClickHouse/blob/master/src/Processors/Transforms/WindowTransform.cpp

use std::any::Any;
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use databend_common_column::types::months_days_micros;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::arithmetics_type::ResultTypeOfUnary;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::Number;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::StringColumn;
use databend_common_expression::types::TimestampType;
use databend_common_expression::with_number_mapped_type;
use databend_common_expression::with_number_type;
use databend_common_functions::scalars::dt_func::date_arithmetic::EvalMonthsImpl;
use databend_common_functions::scalars::dt_func::date_conversion::calc_date_to_timestamp;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_sql::plans::WindowFuncFrameUnits;

use super::WindowFunctionInfo;
use super::frame_bound::FrameBound;
use super::window_function::WindowAggregateImpl;
use super::window_function::WindowFunctionImpl;

#[derive(Debug, Clone)]
pub struct WindowSortDesc {
    pub offset: usize,
    pub asc: bool,
    pub nulls_first: bool,
    // Used for check null frame.
    pub is_nullable: bool,
}

impl From<WindowSortDesc> for SortColumnDescription {
    fn from(value: WindowSortDesc) -> Self {
        SortColumnDescription {
            offset: value.offset,
            asc: value.asc,
            nulls_first: value.nulls_first,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Default)]
pub(super) struct RowPtr {
    pub(super) block: usize,
    pub(super) row: usize,
}

impl RowPtr {
    pub(super) fn new(block: usize, row: usize) -> Self {
        Self { block, row }
    }

    fn update(&mut self, other: Self) -> bool {
        let update_block = self.block != other.block;
        *self = other;
        update_block
    }
}

#[derive(Clone)]
pub(super) struct WindowBlock {
    pub(super) block: DataBlock,
    pub(super) builder: ColumnBuilder,
    pub(super) start_row_index: usize,
}

pub(super) struct WindowBlockView<'a> {
    blocks: &'a VecDeque<WindowBlock>,
    first_block: usize,
    next_block_start_row: usize,
}

impl<'a> WindowBlockView<'a> {
    #[inline]
    pub(super) fn new(
        blocks: &'a VecDeque<WindowBlock>,
        first_block: usize,
        next_block_start_row: usize,
    ) -> Self {
        Self {
            blocks,
            first_block,
            next_block_start_row,
        }
    }

    #[inline]
    pub(super) fn block(&self, block_idx: usize) -> &'a DataBlock {
        debug_assert!(block_idx >= self.first_block);
        &self.blocks[block_idx - self.first_block].block
    }

    #[inline]
    pub(super) fn row_index(&self, ptr: RowPtr) -> usize {
        if ptr.block == self.first_block + self.blocks.len() {
            debug_assert_eq!(ptr.row, 0);
            return self.next_block_start_row;
        }
        debug_assert!(ptr.block >= self.first_block);
        self.blocks[ptr.block - self.first_block].start_row_index + ptr.row
    }

    pub(super) fn ranges(
        &self,
        start: RowPtr,
        end: RowPtr,
    ) -> impl DoubleEndedIterator<Item = (usize, &'a DataBlock, Range<usize>)> + '_ {
        debug_assert!(start <= end);
        let end_block = if start == end {
            start.block
        } else if end.row == 0 {
            end.block
        } else {
            end.block + 1
        };
        (start.block..end_block).filter_map(move |block_idx| {
            let data = self.block(block_idx);
            let start_row = if block_idx == start.block {
                start.row
            } else {
                0
            };
            let end_row = if block_idx == end.block {
                end.row
            } else {
                data.num_rows()
            };
            (start_row < end_row).then_some((block_idx, data, start_row..end_row))
        })
    }
}

/// The input [`DataBlock`] of [`TransformWindow`] should be sorted by partition and order by columns.
///
/// Window function will not change the rows count of the original data.
pub struct TransformWindow {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    state: ProcessorState,
    input_is_finished: bool,

    func: WindowFunctionImpl,

    partition_indices: Vec<usize>,
    // The second field indicate if the order by column is nullable.
    order_by: Vec<WindowSortDesc>,
    /// Session function context. RANGE frames with INTERVAL offsets on
    /// DATE/TIMESTAMP order keys do month arithmetic in the session time zone.
    func_ctx: FunctionContext,

    /// A queue of data blocks that we need to process.
    /// If partition is ended, we may free the data block from front of the queue.
    blocks: VecDeque<WindowBlock>,
    /// A queue of data blocks that can be output.
    outputs: VecDeque<DataBlock>,

    /// The monotonically increasing index of the current block in the queue.
    first_block: usize,
    next_output_block: usize,
    /// Global row index assigned to the first row of the next pushed block.
    next_block_start_row: usize,

    // Partition: [`partition_start`, `partition_end`). `partition_end` is excluded.
    partition_start: RowPtr,
    partition_end: RowPtr,
    partition_ended: bool,
    partition_size: usize,

    // Frame: [`frame_start`, `frame_end`). `frame_end` is excluded.
    frame_unit: WindowFuncFrameUnits,
    start_bound: FrameBound,
    end_bound: FrameBound,

    // Only used for ROWS frame, default value: 0. (when not used)
    rows_start_bound: usize,
    rows_end_bound: usize,

    // NULL frame is a special RANGE frame, we need to check if the frame is a null frame.
    need_check_null_frame: bool,
    // If current frame is a null frame. This is only used when `need_check_null_frame` is true.
    is_null_frame: bool,

    frame_start: RowPtr,
    frame_end: RowPtr,
    frame_started: bool,
    frame_ended: bool,

    // Can be used to optimize window frame sliding.
    prev_frame_start: RowPtr,
    prev_frame_end: RowPtr,

    current_row: RowPtr,

    /// The start of current peer group.
    /// For ROWS frame, it is the same as `current_row`.
    /// For RANGE frame, `peer_group_start` <= `current_row`
    peer_group_start: RowPtr,
    peer_group_end: RowPtr,
    peer_group_ended: bool,
    need_peer: bool,

    // Used for row_number
    current_row_in_partition: usize,
    // used for dense_rank and rank
    current_rank: usize,
    current_rank_count: usize,
    current_dense_rank: usize,

    // If `is_empty_frame`, the window function result of non-NULL rows will be NULL.
    is_empty_frame: bool,
    // If window function is ranking function
    is_ranking: bool,
}

impl TransformWindow {
    fn blocks_end(&self) -> RowPtr {
        RowPtr::new(self.first_block + self.blocks.len(), 0)
    }

    fn block_rows(&self, index: &RowPtr) -> usize {
        self.block_at(index).num_rows()
    }

    fn block_at(&self, index: &RowPtr) -> &DataBlock {
        &self.blocks[index.block - self.first_block].block
    }

    fn entry_at(&self, index: &RowPtr, column_index: usize) -> &BlockEntry {
        self.block_at(index).get_by_offset(column_index)
    }

    fn add_rows_within_partition(&self, mut cur: RowPtr, mut n: usize) -> RowPtr {
        debug_assert!(cur.ge(&self.partition_start) && cur.le(&self.partition_end));

        let end = &self.partition_end;
        while cur.block < end.block {
            let rows = self.block_rows(&cur);
            if cur.row + n < rows {
                cur.row += n;
                return cur;
            }
            n -= rows - cur.row;
            cur.block += 1;
            cur.row = 0;
        }
        cur.row = end.row.min(cur.row + n);
        cur
    }

    /// Advance the partition end to the next partition or the end of the data.
    fn advance_partition(&mut self) {
        if self.partition_ended {
            return;
        }

        let end = self.blocks_end();

        if self.input_is_finished {
            self.partition_ended = true;
            assert_eq!(self.partition_end, end);
            return;
        }

        if self.partition_end == end {
            return;
        }

        debug_assert!(end.block == self.partition_end.block + 1);

        if self.partition_indices.is_empty() {
            self.partition_size += self.block_rows(&self.partition_end);
            self.partition_end = end;
            return;
        }

        debug_assert!(self.partition_start <= self.prev_frame_start);

        let block_rows = self.block_rows(&self.partition_end);

        // Should use `prev_frame_start` or `peer_group_start` because the block at `partition_start` may already be popped out of the buffer queue.
        let index = if self.is_ranking {
            self.peer_group_start
        } else {
            self.prev_frame_start
        };

        // STEP 1: The partition goes on while every partition column equals its value at `index`,
        // so it ends at the first row where any column changes. The rows are scanned in chunks
        // that double in size, so each column compares at most about twice as many rows as the
        // partition holds: a column that never changes does not scan the rest of the block
        // before the next column ends the partition.
        let mut chunk = 1;
        while self.partition_end.row < block_rows {
            let begin = self.partition_end.row;
            let end = (begin + chunk).min(block_rows);
            let mut len = end - begin;
            for &offset in &self.partition_indices {
                if len == 0 {
                    break;
                }
                len = leading_entries_eq(
                    self.entry_at(&index, offset),
                    index.row,
                    self.entry_at(&self.partition_end, offset),
                    begin..begin + len,
                );
            }
            self.partition_end.row += len;
            self.partition_size += len;

            // STEP 2: If a partition column has changed in this block, we have reached the end
            // of the partition.
            if begin + len < end {
                self.partition_ended = true;
                return;
            }
            chunk *= 2;
        }

        assert_eq!(self.partition_end.row, block_rows);
        self.partition_end.block += 1;
        self.partition_end.row = 0;
        assert!(!self.partition_ended && self.partition_end == end);
    }

    fn advance_frame_start_rows_preceding(&mut self, n: usize) {
        if self.current_row_in_partition - 1 <= n {
            self.frame_start = self.partition_start;
        } else {
            self.frame_start = self.advance_row(self.prev_frame_start);
        }
        self.frame_started = true;
    }

    fn advance_frame_start_rows_following(&mut self, n: usize) {
        self.frame_start = if self.current_row_in_partition == 1 {
            self.add_rows_within_partition(self.current_row, n)
        } else {
            self.advance_row(self.prev_frame_start)
                .min(self.partition_end)
        };
        self.frame_started = self.partition_ended || self.frame_start < self.partition_end;
    }

    fn advance_frame_end_rows_preceding(&mut self, n: usize) {
        match (self.current_row_in_partition - 1).cmp(&n) {
            Ordering::Less => {
                self.frame_end = self.partition_start;
            }
            Ordering::Equal => {
                self.frame_end = self.advance_row(self.partition_start);
            }
            Ordering::Greater => {
                self.frame_end = self.advance_row(self.prev_frame_end);
            }
        }
        self.frame_ended = true;
    }

    fn advance_frame_end_rows_following(&mut self, n: usize) {
        self.frame_end = if self.current_row_in_partition == 1 {
            let next_end = self.add_rows_within_partition(self.current_row, n);
            self.frame_ended = self.partition_ended || next_end < self.partition_end;
            // `self.frame_end` is excluded.
            self.advance_row(next_end)
        } else {
            self.frame_ended = self.partition_ended || self.prev_frame_end < self.partition_end;
            self.advance_row(self.prev_frame_end)
        }
        .min(self.partition_end);
    }

    /// This function is used for both `ROWS` and `RANGE`.
    fn advance_frame_end_current_row(&mut self) {
        // Every frame must be processed to the end of the input block if the its partition is started.
        debug_assert!(
            self.frame_end.block == self.partition_end.block
                || self.frame_end.block + 1 == self.partition_end.block
        );

        if self.frame_end == self.partition_end {
            self.frame_ended = self.partition_ended;
            return;
        }

        let rows_end = if self.partition_end.row == 0 {
            debug_assert!(self.partition_end == self.blocks_end());
            self.block_rows(&self.frame_end)
        } else {
            self.partition_end.row
        };

        debug_assert!(self.frame_end.row < rows_end);
        while self.frame_end.row < rows_end {
            if !self.are_peers(&self.current_row, &self.frame_end, true) {
                self.frame_ended = true;
                return;
            }
            self.frame_end.row += 1;
        }

        if self.frame_end.row == self.block_rows(&self.frame_end) {
            self.frame_end.block += 1;
            self.frame_end.row = 0;
        }

        debug_assert!(self.frame_end == self.partition_end);
        self.frame_ended = self.partition_ended;
    }

    /// Advance the current row to the next row
    /// if the current row is the last row of the current block, advance the current block and row = 0
    fn advance_row(&self, mut row: RowPtr) -> RowPtr {
        debug_assert!(row.block >= self.first_block);
        if row == self.blocks_end() {
            return row;
        }
        if row.row < self.block_rows(&row) - 1 {
            row.row += 1;
        } else {
            row.block += 1;
            row.row = 0;
        }
        row
    }

    /// Goback the row to the preceding one row
    fn goback_row(&self, mut row: RowPtr) -> Option<RowPtr> {
        if row.row != 0 {
            row.row -= 1;
        } else if row.block == 0 {
            return None;
        } else {
            row.block -= 1;
            row.row = self.block_rows(&row) - 1;
        }
        Some(row)
    }

    /// calculate peer_group_end
    fn advance_peer_group_end(&mut self, mut row: RowPtr) {
        if !self.need_peer {
            return;
        }

        let current_row = row;
        while row < self.partition_end {
            row = self.advance_row(row);
            if row == self.partition_end {
                break;
            }
            if self.are_peers(&current_row, &row, false) {
                continue;
            } else {
                self.peer_group_end = row;
                self.peer_group_ended = true;
                return;
            }
        }
        self.peer_group_ended = self.partition_ended;
        self.peer_group_end = self.partition_end;
    }

    /// If the two rows are within the same peer group.
    fn are_peers(&self, lhs: &RowPtr, rhs: &RowPtr, for_computing_bound: bool) -> bool {
        if lhs == rhs {
            return true;
        }
        if lhs.block < self.first_block {
            return false;
        }

        if self.frame_unit.is_rows() && for_computing_bound {
            // For ROWS frame, the row's peer is only the row itself.
            return false;
        }

        for desc in &self.order_by {
            let lhs_col = self.entry_at(lhs, desc.offset);
            let rhs_col = self.entry_at(rhs, desc.offset);

            if unsafe { lhs_col.index_unchecked(lhs.row) != rhs_col.index_unchecked(rhs.row) } {
                return false;
            }
        }
        true
    }

    /// The last partition's blocks and sliding aggregate buffers are only
    /// released when a new partition starts, and the processor is kept until
    /// the query ends, so release them once the processor finishes.
    fn release_blocks(&mut self) {
        self.blocks = VecDeque::new();
        self.outputs = VecDeque::new();
        self.func.release();
    }

    fn check_outputs(&mut self) {
        while self.next_output_block - self.first_block < self.blocks.len() {
            let block = &mut self.blocks[self.next_output_block - self.first_block];

            if block.block.num_rows() == block.builder.len() {
                // Can output
                let mut output = block.block.clone();
                let data_type = block.builder.data_type();
                // The memory of the builder can be released.
                let builder = std::mem::replace(
                    &mut block.builder,
                    ColumnBuilder::with_capacity(&data_type, 0),
                );
                let new_column = builder.build();
                output.add_column(new_column);
                self.outputs.push_back(output);
                self.next_output_block += 1;
            } else {
                break;
            }
        }

        // Release memory that is no longer needed.
        let first_used_block = if self.is_ranking {
            self.next_output_block.min(self.peer_group_start.block)
        } else {
            self.next_output_block.min(self.prev_frame_start.block)
        }
        .min(self.current_row.block);

        if self.first_block < first_used_block {
            self.blocks.drain(..first_used_block - self.first_block);
            self.first_block = first_used_block;
        }
    }

    #[inline]
    fn merge_result_of_current_row(&mut self) -> Result<()> {
        if let WindowFunctionImpl::Aggregate(agg) = &mut self.func {
            return agg.emit_result(&mut self.blocks, self.first_block, self.current_row);
        }

        match &self.func {
            WindowFunctionImpl::Aggregate(_) => unreachable!(),
            WindowFunctionImpl::RowNumber => {
                let builder = &mut self.blocks[self.current_row.block - self.first_block].builder;
                builder.push(ScalarRef::Number(NumberScalar::UInt64(
                    self.current_row_in_partition as u64,
                )));
            }
            WindowFunctionImpl::Rank => {
                let builder = &mut self.blocks[self.current_row.block - self.first_block].builder;
                builder.push(ScalarRef::Number(NumberScalar::UInt64(
                    self.current_rank as u64,
                )));
            }
            WindowFunctionImpl::DenseRank => {
                let builder = &mut self.blocks[self.current_row.block - self.first_block].builder;
                builder.push(ScalarRef::Number(NumberScalar::UInt64(
                    self.current_dense_rank as u64,
                )));
            }
            WindowFunctionImpl::PercentRank => {
                let builder = &mut self.blocks[self.current_row.block - self.first_block].builder;
                let percent = if self.partition_size <= 1 {
                    0_f64
                } else {
                    ((self.current_rank - 1) as f64) / ((self.partition_size - 1) as f64)
                };
                builder.push(ScalarRef::Number(NumberScalar::Float64(percent.into())));
            }
            WindowFunctionImpl::LagLead(ll) => {
                let value = if self.frame_start == self.frame_end {
                    match &ll.default {
                        None => Scalar::Null,
                        Some(col) => self.blocks[self.current_row.block - self.first_block]
                            .block
                            .get_by_offset(*col)
                            .index(self.current_row.row)
                            .unwrap()
                            .to_owned(),
                    }
                } else {
                    let value: Option<_> = try {
                        self.blocks
                            .get(self.frame_start.block - self.first_block)?
                            .block
                            .get_by_offset(ll.arg)
                            .index(self.frame_start.row)?
                            .to_owned()
                    };
                    value.unwrap()
                };

                let builder = &mut self.blocks[self.current_row.block - self.first_block].builder;
                builder.push(value.as_ref());
            }
            WindowFunctionImpl::NthValue(func) => {
                let value = if self.frame_start == self.frame_end {
                    Scalar::Null
                } else if let Some(mut n) = func.n {
                    let mut cur = self.frame_start;
                    // n is counting from 1
                    while n > 1 && cur < self.frame_end {
                        cur = self.advance_row(cur);
                        n -= 1;
                    }
                    if cur != self.frame_end {
                        self.get_nth_value_by_ignoring_nulls(cur, func.arg, func.ignore_null, true)
                    } else {
                        // No such row
                        Scalar::Null
                    }
                } else {
                    // last_value
                    match self.goback_row(self.frame_end) {
                        Some(cur) => {
                            debug_assert!(self.frame_start <= cur);
                            self.get_nth_value_by_ignoring_nulls(
                                cur,
                                func.arg,
                                func.ignore_null,
                                false,
                            )
                        }
                        None => Scalar::Null,
                    }
                };
                let builder = &mut self.blocks[self.current_row.block - self.first_block].builder;
                builder.push(value.as_ref());
            }
            WindowFunctionImpl::Ntile(ntile) => {
                let num_partition_rows = if self.partition_indices.is_empty() {
                    let mut rows = 0;
                    for i in self.frame_start.block..self.frame_end.block {
                        let row_ptr = RowPtr { block: i, row: 0 };
                        rows += self.block_rows(&row_ptr);
                    }
                    rows
                } else {
                    self.partition_size
                };
                let builder = &mut self.blocks[self.current_row.block - self.first_block].builder;
                let bucket = ntile.compute_nitle(self.current_row_in_partition, num_partition_rows);
                builder.push(ScalarRef::Number(NumberScalar::UInt64(bucket as u64)));
            }
            WindowFunctionImpl::CumeDist => {
                let cume_rows = {
                    let mut rows = 0;
                    let mut row = self.partition_start;
                    while row < self.peer_group_end {
                        row = self.advance_row(row);
                        rows += 1;
                    }
                    rows
                };

                let builder = &mut self.blocks[self.current_row.block - self.first_block].builder;

                let cume_dist = if self.partition_size > 0 {
                    cume_rows as f64 / self.partition_size as f64
                } else {
                    0_f64
                };
                builder.push(ScalarRef::Number(NumberScalar::Float64(cume_dist.into())));
            }
        };

        Ok(())
    }

    #[inline]
    fn if_need_check_null_frame(&self) -> bool {
        self.frame_unit.is_range() && self.order_by.len() == 1 && self.order_by[0].is_nullable
    }

    #[inline]
    fn is_in_null_frame(&self) -> bool {
        // Only RANGE frame could be null frame.
        debug_assert!(self.frame_unit.is_range());
        debug_assert!(self.order_by.len() == 1);
        let col = self.entry_at(&self.current_row, self.order_by[0].offset);
        let value = unsafe { col.index_unchecked(self.current_row.row) };
        value.is_null()
    }

    #[inline]
    fn get_nth_value_by_ignoring_nulls(
        &self,
        mut cur: RowPtr,
        arg_index: usize,
        ignore_null: bool,
        advance: bool,
    ) -> Scalar {
        if !ignore_null {
            let entry = self.entry_at(&cur, arg_index);
            return unsafe { entry.index_unchecked(cur.row).to_owned() };
        }

        let mut cur_entry = None;
        loop {
            match advance {
                true if cur >= self.frame_end => return Scalar::Null,
                false if cur < self.frame_start => return Scalar::Null,
                _ => {}
            }

            match cur_entry.get_or_insert_with(|| self.entry_at(&cur, arg_index)) {
                BlockEntry::Const(scalar, _, _) => {
                    // If value is Scalar we can directly skip this block.
                    if !scalar.is_null() {
                        return scalar.to_owned();
                    }
                    if advance {
                        cur.block += 1;
                    } else {
                        cur.row = 0;
                        match self.goback_row(cur) {
                            Some(row) => cur = row,
                            None => return Scalar::Null,
                        }
                    }
                    cur_entry = None;
                }
                BlockEntry::Column(col) => {
                    let value = col.index(cur.row).unwrap();
                    if !value.is_null() {
                        return value.to_owned();
                    }

                    if cur.update(if advance {
                        self.advance_row(cur)
                    } else {
                        match self.goback_row(cur) {
                            Some(row) => row,
                            None => return Scalar::Null,
                        }
                    }) {
                        cur_entry = None;
                    }
                }
            }
        }
    }
}

// For ROWS frame
impl TransformWindow {
    /// Cannot be cloned because every [`TransformWindow`] has one independent `place`.
    pub fn try_create_rows(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        func: WindowFunctionInfo,
        partition_indices: Vec<usize>,
        order_by: Vec<WindowSortDesc>,
        bounds: (FrameBound, FrameBound),
        func_ctx: FunctionContext,
    ) -> Result<Self> {
        let (start_bound, end_bound) = bounds;
        let is_sliding = !matches!(start_bound, FrameBound::Preceding(None));
        let func = WindowFunctionImpl::try_create(func, is_sliding)?;

        let is_empty_frame = start_bound > end_bound;
        let is_ranking = matches!(
            func,
            WindowFunctionImpl::RowNumber
                | WindowFunctionImpl::Rank
                | WindowFunctionImpl::DenseRank
        );

        let rows_start_bound = start_bound
            .get_inner()
            .and_then(|scalar| scalar.get_i64())
            .unwrap_or_default() as usize;
        let rows_end_bound = end_bound
            .get_inner()
            .and_then(|scalar| scalar.get_i64())
            .unwrap_or_default() as usize;

        Ok(Self {
            input,
            output,
            state: ProcessorState::Consume,
            func,
            partition_indices,
            order_by,
            func_ctx,
            blocks: VecDeque::new(),
            outputs: VecDeque::new(),
            first_block: 0,
            next_output_block: 0,
            next_block_start_row: 0,
            partition_start: RowPtr::default(),
            partition_end: RowPtr::default(),
            partition_ended: false,
            partition_size: 0,
            frame_unit: WindowFuncFrameUnits::Rows,
            start_bound,
            end_bound,
            rows_start_bound,
            rows_end_bound,
            need_check_null_frame: false,
            is_null_frame: false,
            frame_start: RowPtr::default(),
            frame_end: RowPtr::default(),
            frame_started: false,
            frame_ended: false,
            prev_frame_start: RowPtr::default(),
            prev_frame_end: RowPtr::default(),
            peer_group_start: RowPtr::default(),
            peer_group_end: RowPtr::default(),
            peer_group_ended: false,
            need_peer: false,
            current_row: RowPtr::default(),
            current_row_in_partition: 1,
            current_rank: 1,
            current_rank_count: 1,
            current_dense_rank: 1,
            input_is_finished: false,
            is_empty_frame,
            is_ranking,
        })
    }
}

// For RANGE frame
impl TransformWindow {
    /// Cannot be cloned because every [`TransformWindow`] has one independent `place`.
    pub fn try_create_range(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        func: WindowFunctionInfo,
        partition_indices: Vec<usize>,
        order_by: Vec<WindowSortDesc>,
        bounds: (FrameBound, FrameBound),
        func_ctx: FunctionContext,
    ) -> Result<Self> {
        let (start_bound, end_bound) = bounds;
        let is_sliding = !matches!(start_bound, FrameBound::Preceding(None));
        let func = WindowFunctionImpl::try_create(func, is_sliding)?;

        let is_empty_frame = start_bound > end_bound;
        let is_ranking = matches!(
            func,
            WindowFunctionImpl::RowNumber
                | WindowFunctionImpl::Rank
                | WindowFunctionImpl::DenseRank
        );

        // If the window clause is a specific RANGE window, we should deal with the frame with all NULL values.
        let need_check_null_frame = if order_by.len() == 1 {
            order_by[0].is_nullable
        } else {
            false
        };

        let need_peer = matches!(func, WindowFunctionImpl::CumeDist);

        Ok(Self {
            input,
            output,
            state: ProcessorState::Consume,
            func,
            partition_indices,
            order_by,
            func_ctx,
            blocks: VecDeque::new(),
            outputs: VecDeque::new(),
            first_block: 0,
            next_output_block: 0,
            next_block_start_row: 0,
            partition_start: RowPtr::default(),
            partition_end: RowPtr::default(),
            partition_ended: false,
            partition_size: 0,
            frame_unit: WindowFuncFrameUnits::Range,
            start_bound,
            end_bound,
            rows_start_bound: 0,
            rows_end_bound: 0,
            need_check_null_frame,
            is_null_frame: false,
            frame_start: RowPtr::default(),
            frame_end: RowPtr::default(),
            frame_started: false,
            frame_ended: false,
            prev_frame_start: RowPtr::default(),
            prev_frame_end: RowPtr::default(),
            peer_group_start: RowPtr::default(),
            peer_group_end: RowPtr::default(),
            peer_group_ended: false,
            need_peer,
            current_row: RowPtr::default(),
            current_row_in_partition: 1,
            current_rank: 1,
            current_rank_count: 1,
            current_dense_rank: 1,
            input_is_finished: false,
            is_empty_frame,
            is_ranking,
        })
    }

    fn advance_frame_start(&mut self) -> Result<()> {
        if self.frame_started {
            return Ok(());
        }
        match &self.start_bound {
            FrameBound::CurrentRow => {
                debug_assert!(self.partition_start <= self.peer_group_start);
                debug_assert!(self.peer_group_start < self.partition_end);
                debug_assert!(self.peer_group_start <= self.current_row);

                self.frame_started = true;
                if self.frame_unit.is_range() {
                    self.frame_start = self.peer_group_start;
                } else {
                    self.frame_start = self.current_row;
                }
            }
            FrameBound::Preceding(Some(n)) => {
                debug_assert!(self.frame_unit.is_rows() || self.order_by.len() == 1);

                if self.is_null_frame {
                    self.frame_started = true;
                    self.frame_start = self.peer_group_start;
                } else if self.frame_unit.is_rows() {
                    self.advance_frame_start_rows_preceding(self.rows_start_bound);
                } else if self.order_by[0].is_nullable {
                    self.advance_frame_nullable_range::<FrameStart>(n.clone(), true)?;
                } else {
                    self.advance_frame_range::<FrameStart>(n.clone(), true)?;
                }
            }
            FrameBound::Preceding(_) => {
                self.frame_started = true;
            }
            FrameBound::Following(Some(n)) => {
                debug_assert!(self.frame_unit.is_rows() || self.order_by.len() == 1);

                if self.is_null_frame {
                    self.frame_started = true;
                    self.frame_start = self.peer_group_start;
                } else if self.frame_unit.is_rows() {
                    self.advance_frame_start_rows_following(self.rows_start_bound);
                } else if self.order_by[0].is_nullable {
                    self.advance_frame_nullable_range::<FrameStart>(n.clone(), false)?;
                } else {
                    self.advance_frame_range::<FrameStart>(n.clone(), false)?;
                }
            }
            FrameBound::Following(_) => {
                unreachable!()
            }
        }
        Ok(())
    }

    fn advance_frame_end(&mut self) -> Result<()> {
        debug_assert!(!self.frame_ended);

        match &self.end_bound {
            FrameBound::CurrentRow => {
                self.advance_frame_end_current_row();
            }
            FrameBound::Preceding(Some(n)) => {
                debug_assert!(self.frame_unit.is_rows() || self.order_by.len() == 1);

                if self.is_null_frame {
                    self.advance_frame_end_current_row();
                } else if self.frame_unit.is_rows() {
                    self.advance_frame_end_rows_preceding(self.rows_end_bound);
                } else if self.order_by[0].is_nullable {
                    self.advance_frame_nullable_range::<FrameEnd>(n.clone(), true)?;
                } else {
                    self.advance_frame_range::<FrameEnd>(n.clone(), true)?
                }
            }
            FrameBound::Preceding(_) => {
                unreachable!()
            }
            FrameBound::Following(Some(n)) => {
                debug_assert!(self.frame_unit.is_rows() || self.order_by.len() == 1);

                if self.is_null_frame {
                    self.advance_frame_end_current_row();
                } else if self.frame_unit.is_rows() {
                    self.advance_frame_end_rows_following(self.rows_end_bound);
                } else if self.order_by[0].is_nullable {
                    self.advance_frame_nullable_range::<FrameEnd>(n.clone(), false)?;
                } else {
                    self.advance_frame_range::<FrameEnd>(n.clone(), false)?;
                }
            }
            FrameBound::Following(_) => {
                self.frame_ended = self.partition_ended;
                self.frame_end = self.partition_end;
            }
        }
        Ok(())
    }

    fn compute_on_frame(&mut self) -> Result<()> {
        debug_assert!(self.frame_started);
        debug_assert!(self.frame_ended);
        debug_assert!(self.partition_start <= self.frame_start);
        debug_assert!(self.frame_end <= self.partition_end);
        if self.frame_start > self.frame_end
            || self.prev_frame_start > self.prev_frame_end
            || self.frame_start < self.prev_frame_start
            || self.frame_end < self.prev_frame_end
        {
            return Err(ErrorCode::Internal(format!(
                "window frame bounds must be valid and monotonic within a partition: prev=[{:?}, {:?}), cur=[{:?}, {:?})",
                self.prev_frame_start, self.prev_frame_end, self.frame_start, self.frame_end
            )));
        }

        let blocks =
            WindowBlockView::new(&self.blocks, self.first_block, self.next_block_start_row);
        match &mut self.func {
            WindowFunctionImpl::Aggregate(WindowAggregateImpl::SingleState(agg)) => {
                let (rows_start, rows_end, reset) = if self.frame_start == self.prev_frame_start {
                    (self.prev_frame_end, self.frame_end, false)
                } else {
                    (self.frame_start, self.frame_end, true)
                };

                if reset {
                    agg.reset();
                }

                for (_, data, range) in blocks.ranges(rows_start, rows_end) {
                    let cols = agg.arg_columns(data);
                    for row in range {
                        agg.accumulate_row(cols, row)?;
                    }
                }
                Ok(())
            }
            WindowFunctionImpl::Aggregate(WindowAggregateImpl::BitmaskRmq(rmq)) => rmq.sync_frame(
                &blocks,
                self.frame_start,
                self.frame_end,
                self.prev_frame_end,
            ),
            WindowFunctionImpl::Aggregate(WindowAggregateImpl::MinMaxDeque(deque)) => deque
                .sync_frame(
                    &blocks,
                    self.frame_start,
                    self.frame_end,
                    self.prev_frame_end,
                ),
            WindowFunctionImpl::Aggregate(WindowAggregateImpl::TwoStack(two_stack)) => two_stack
                .sync_frame(
                    &blocks,
                    self.frame_start,
                    self.frame_end,
                    self.prev_frame_end,
                ),
            _ => Ok(()),
        }
    }

    /// When adding a [`DataBlock`], we compute the aggregations to the end.
    ///
    /// For each row in the input block,
    /// compute the aggregation result of its window frame and add it into result column buffer.
    ///
    /// If not reach the end bound of the window frame, hold the temporary aggregation value in `state_place`.
    ///
    /// Once collect all the results of one input [`DataBlock`], attach the corresponding result column to the input as output.
    fn add_block(&mut self, data: Option<DataBlock>) -> Result<()> {
        if let Some(block) = data
            && !block.is_empty()
        {
            let num_rows = block.num_rows();
            let start_row_index = self.next_block_start_row;
            self.next_block_start_row += num_rows;
            self.blocks.push_back(WindowBlock {
                builder: ColumnBuilder::with_capacity(&self.func.return_type()?, num_rows),
                block,
                start_row_index,
            });
        }

        // Each loop will do:
        // 1. Try to advance the partition.
        // 2. Try to advance the frame (if the frame is not started or ended, break the loop and end the process).
        // 3.1 Compute the aggregation for current frame.
        // 3.2 Compute general information (row number, rank, ...)
        // 4. If the partition is not ended, break the loop;
        //    else start next partition.
        loop {
            // 1.
            self.advance_partition();

            debug_assert!(self.partition_ended || self.partition_end == self.blocks_end());
            debug_assert!({
                if self.partition_ended && self.partition_end == self.blocks_end() {
                    self.input_is_finished
                } else {
                    true
                }
            });

            while self.current_row < self.partition_end {
                if !self.are_peers(&self.peer_group_start, &self.current_row, false) {
                    self.peer_group_start = self.current_row;
                    self.peer_group_end = self.current_row;
                    self.peer_group_ended = false;
                    self.current_dense_rank += 1;
                    self.current_rank = self.current_row_in_partition;

                    // peer changed, re-calculate peer end.
                    self.advance_peer_group_end(self.peer_group_start);

                    // If current peer group is a null frame, there will be no null frame in this partition again;
                    // if current peer group is not a null frame, we may need to check it in the codes below.
                    self.is_null_frame = false;
                } else if self.is_null_frame {
                    // Only one null frame can exist in one partition, so we don't need to check it again.
                    self.need_check_null_frame = false;
                } else if self.is_ranking {
                    self.peer_group_start = self.current_row;
                }

                // execute only once for each partition.
                if self.peer_group_start == self.partition_start {
                    self.advance_peer_group_end(self.current_row);
                }

                if self.need_peer && self.partition_ended {
                    self.peer_group_ended = true;
                }

                if self.need_peer && !self.peer_group_ended {
                    debug_assert!(!self.input_is_finished);
                    debug_assert!(!self.partition_ended);
                    break;
                }

                // 2.
                if self.need_check_null_frame {
                    self.is_null_frame = self.is_in_null_frame();
                }

                if self.is_empty_frame && !self.is_null_frame {
                    // Non-NULL empty frame, no need to advance bounds.
                    self.func.reset();
                } else if !self.is_ranking {
                    self.advance_frame_start()?;
                    if !self.frame_started {
                        debug_assert!(!self.input_is_finished);
                        debug_assert!(!self.partition_ended);
                        break;
                    }

                    if self.frame_end < self.frame_start {
                        self.frame_end = self.frame_start;
                    }

                    self.advance_frame_end()?;
                    if !self.frame_ended {
                        debug_assert!(!self.input_is_finished);
                        debug_assert!(!self.partition_ended);
                        break;
                    }

                    // 3.1
                    self.compute_on_frame()?;
                }

                self.merge_result_of_current_row()?;

                // 3.2
                self.current_row = self.advance_row(self.current_row);
                self.current_row_in_partition += 1;
                self.prev_frame_start = self.frame_start;
                self.prev_frame_end = self.frame_end;
                self.frame_started = false;
                self.frame_ended = false;
            }

            if self.input_is_finished {
                return Ok(());
            }

            // 4.
            if !self.partition_ended {
                debug_assert!(self.partition_end == self.blocks_end());
                break;
            }

            // start to new partition
            {
                // reset function
                self.func.reset();

                // reset partition
                self.partition_start = self.partition_end;
                self.partition_end = self.advance_row(self.partition_end);
                self.partition_ended = false;
                self.partition_size = 1;

                // reset frames
                self.need_check_null_frame = self.if_need_check_null_frame();
                self.is_null_frame = false;
                self.frame_start = self.partition_start;
                self.frame_end = self.partition_start;
                self.prev_frame_start = self.frame_start;
                self.prev_frame_end = self.frame_end;

                // reset peer group
                self.peer_group_start = self.partition_start;
                self.peer_group_end = self.partition_start;

                // reset row number, rank, ...
                self.current_row_in_partition = 1;
                self.current_rank = 1;
                self.current_rank_count = 1;
                self.current_dense_rank = 1;
            }
        }

        Ok(())
    }
}

/// Used for `RANGE` frame to compare the value of the column at `cmp_row` with the value of the column at `ref_row` add/sub `offset`.
///
/// Returns the ordering of the value at `cmp_row` with the value at `ref_row` add/sub `offset`.
fn compare_number<T: Number + ResultTypeOfUnary>(
    cmp_v: T,
    ref_v: T,
    offset: T,
    is_preceding: bool,
) -> Result<Ordering> {
    let res = if is_preceding {
        ref_v.checked_sub(offset)
    } else {
        ref_v.checked_add(offset)
    };

    let ordering = if let Some(res) = res {
        // Not overflow
        cmp_v.cmp(&res)
    } else if is_preceding {
        Ordering::Greater
    } else {
        Ordering::Less
    };
    Ok(ordering)
}

enum DateOffset {
    Days(i64),
    Interval(months_days_micros),
}

fn prepare_date_offset(offset: ScalarRef) -> Result<DateOffset> {
    if let Some(n) = offset.get_i64() {
        Ok(DateOffset::Days(n))
    } else if let Some(n) = offset.as_interval() {
        Ok(DateOffset::Interval(*n))
    } else {
        Err(ErrorCode::IllegalDataType(
            "window function `RANGE BETWEEN` for DATE `ORDER BY` must use numeric or interval",
        ))
    }
}

fn compare_date(
    cmp_v: i32,
    ref_v: i32,
    offset: &DateOffset,
    is_preceding: bool,
    func_ctx: &FunctionContext,
) -> Result<Ordering> {
    match offset {
        DateOffset::Days(n) => {
            let res = if is_preceding {
                (ref_v as i64).checked_sub(*n)
            } else {
                (ref_v as i64).checked_add(*n)
            };
            let ordering = if let Some(res) = res {
                (cmp_v as i64).cmp(&res)
            } else if is_preceding {
                Ordering::Greater
            } else {
                Ordering::Less
            };
            Ok(ordering)
        }
        DateOffset::Interval(n) => {
            let tz = &func_ctx.tz;
            let cmp_v_timestamp = calc_date_to_timestamp(cmp_v, tz)?;
            let ref_v_timestamp = calc_date_to_timestamp(ref_v, tz)?;
            let ref_v_timestamp = if is_preceding {
                timestamp_sub(ref_v_timestamp, n, func_ctx)?
            } else {
                timestamp_add(ref_v_timestamp, n, func_ctx)?
            };
            Ok(cmp_v_timestamp.cmp(&ref_v_timestamp))
        }
    }
}

fn prepare_timestamp_offset(offset: ScalarRef) -> Result<months_days_micros> {
    if let Some(n) = offset.as_interval() {
        Ok(*n)
    } else {
        Err(ErrorCode::IllegalDataType(
            "window function `RANGE BETWEEN` for DATE `ORDER BY` must use interval",
        ))
    }
}

fn compare_timestamp(
    cmp_v: i64,
    ref_v: i64,
    offset: &months_days_micros,
    is_preceding: bool,
    func_ctx: &FunctionContext,
) -> Result<Ordering> {
    let ref_v = if is_preceding {
        timestamp_sub(ref_v, offset, func_ctx)?
    } else {
        timestamp_add(ref_v, offset, func_ctx)?
    };
    Ok(cmp_v.cmp(&ref_v))
}

fn timestamp_add(a: i64, b: &months_days_micros, func_ctx: &FunctionContext) -> Result<i64> {
    let ts = a
        .wrapping_add(b.microseconds())
        .wrapping_add((b.days() as i64).wrapping_mul(86_400_000_000));
    Ok(EvalMonthsImpl::eval_timestamp(
        ts,
        &func_ctx.tz,
        b.months(),
        false,
    )?)
}

fn timestamp_sub(a: i64, b: &months_days_micros, func_ctx: &FunctionContext) -> Result<i64> {
    let ts = a
        .wrapping_sub(b.microseconds())
        .wrapping_sub((b.days() as i64).wrapping_mul(86_400_000_000));
    Ok(EvalMonthsImpl::eval_timestamp(
        ts,
        &func_ctx.tz,
        -b.months(),
        false,
    )?)
}

trait FrameBoundIndex {
    fn bound(window: &TransformWindow) -> RowPtr;
    fn set_bound(window: &mut TransformWindow, bound: RowPtr);
    fn store_state(window: &mut TransformWindow, value: bool);
    fn is_finish(ordering: Ordering, asc: bool) -> bool;
}

struct FrameStart;

impl FrameBoundIndex for FrameStart {
    fn bound(window: &TransformWindow) -> RowPtr {
        window.frame_start
    }

    fn set_bound(window: &mut TransformWindow, bound: RowPtr) {
        window.frame_start = bound;
    }

    fn store_state(window: &mut TransformWindow, value: bool) {
        window.frame_started = value;
    }

    fn is_finish(ordering: Ordering, asc: bool) -> bool {
        if !asc { ordering.reverse() } else { ordering }.is_ge()
    }
}

struct FrameEnd;

impl FrameBoundIndex for FrameEnd {
    fn bound(window: &TransformWindow) -> RowPtr {
        window.frame_end
    }

    fn set_bound(window: &mut TransformWindow, bound: RowPtr) {
        window.frame_end = bound;
    }

    fn store_state(window: &mut TransformWindow, value: bool) {
        window.frame_ended = value;
    }

    fn is_finish(ordering: Ordering, asc: bool) -> bool {
        if !asc { ordering.reverse() } else { ordering }.is_gt()
    }
}

impl TransformWindow {
    fn advance_frame_range<I: FrameBoundIndex>(
        &mut self,
        n_scalar: Scalar,
        is_preceding: bool,
    ) -> Result<()> {
        let WindowSortDesc { offset, asc, .. } = self.order_by[0];

        let preceding = asc == is_preceding;
        let func_ctx = self.func_ctx.clone();
        let ref_entry = self.entry_at(&self.current_row, offset).clone();
        let data_type = ref_entry.data_type().remove_nullable();

        with_number_mapped_type!(|NUM_TYPE| match &data_type {
            DataType::Number(NumberDataType::NUM_TYPE) => {
                let view = ref_entry.downcast::<NumberType<NUM_TYPE>>().unwrap();
                let ref_v = unsafe { view.index_unchecked(self.current_row.row) };
                let n_scalar =
                    NumberType::<NUM_TYPE>::try_downcast_scalar(&n_scalar.as_ref()).unwrap();
                self.advance_frame_range_loop::<I, NumberType<NUM_TYPE>, _>(offset, asc, |cmp_v| {
                    compare_number::<NUM_TYPE>(cmp_v, ref_v, n_scalar, preceding)
                })
            }
            DataType::Date => {
                let view = ref_entry.downcast::<DateType>().unwrap();
                let ref_v = unsafe { view.index_unchecked(self.current_row.row) };
                let date_offset = prepare_date_offset(n_scalar.as_ref())?;
                self.advance_frame_range_loop::<I, DateType, _>(offset, asc, |cmp_v| {
                    compare_date(cmp_v, ref_v, &date_offset, preceding, &func_ctx)
                })
            }
            DataType::Timestamp => {
                let view = ref_entry.downcast::<TimestampType>().unwrap();
                let ref_v = unsafe { view.index_unchecked(self.current_row.row) };
                let timestamp_offset = prepare_timestamp_offset(n_scalar.as_ref())?;
                self.advance_frame_range_loop::<I, TimestampType, _>(offset, asc, |cmp_v| {
                    compare_timestamp(cmp_v, ref_v, &timestamp_offset, preceding, &func_ctx)
                })
            }
            _ => Err(ErrorCode::IllegalDataType(
                "window function `ORDER BY` must use numeric or Date, Timestamp",
            )),
        })
    }

    fn advance_frame_range_loop<I, A, F>(
        &mut self,
        offset: usize,
        asc: bool,
        compare: F,
    ) -> Result<()>
    where
        I: FrameBoundIndex,
        A: AccessType,
        F: Fn(A::ScalarRef<'_>) -> Result<Ordering>,
    {
        let mut bound = I::bound(self);
        let mut finished = false;
        let mut cur_column = None;
        while bound < self.partition_end {
            let cmp_col = cur_column.get_or_insert_with(|| {
                let entry = self.entry_at(&bound, offset);
                entry.downcast::<A>().unwrap()
            });
            let cmp_v = unsafe { cmp_col.index_unchecked(bound.row) };
            if I::is_finish(compare(cmp_v)?, asc) {
                finished = true;
                break;
            }

            if bound.update(self.advance_row(bound)) {
                cur_column = None
            }
        }
        I::set_bound(self, bound);
        I::store_state(self, if finished { true } else { self.partition_ended });
        Ok(())
    }

    fn advance_frame_nullable_range<I: FrameBoundIndex>(
        &mut self,
        n_scalar: Scalar,
        is_preceding: bool,
    ) -> Result<()> {
        let WindowSortDesc {
            offset,
            asc,
            nulls_first,
            ..
        } = self.order_by[0];

        let preceding = asc == is_preceding;
        let func_ctx = self.func_ctx.clone();
        // Current row should not be in the null frame.
        let ref_entry = self
            .entry_at(&self.current_row, offset)
            .clone()
            .remove_nullable();
        with_number_mapped_type!(|NUM_TYPE| match &ref_entry.data_type() {
            DataType::Number(NumberDataType::NUM_TYPE) => {
                let ref_v = unsafe {
                    ref_entry
                        .downcast::<NumberType<NUM_TYPE>>()
                        .unwrap()
                        .index_unchecked(self.current_row.row)
                };
                let n_scalar =
                    NumberType::<NUM_TYPE>::try_downcast_scalar(&n_scalar.as_ref()).unwrap();
                self.advance_frame_nullable_range_loop::<I, NumberType<NUM_TYPE>, _>(
                    offset,
                    asc,
                    nulls_first,
                    |cmp_v| compare_number::<NUM_TYPE>(cmp_v, ref_v, n_scalar, preceding),
                )
            }
            DataType::Date => {
                let ref_v = unsafe {
                    ref_entry
                        .downcast::<DateType>()
                        .unwrap()
                        .index_unchecked(self.current_row.row)
                };
                let date_offset = prepare_date_offset(n_scalar.as_ref())?;
                self.advance_frame_nullable_range_loop::<I, DateType, _>(
                    offset,
                    asc,
                    nulls_first,
                    |cmp_v| compare_date(cmp_v, ref_v, &date_offset, preceding, &func_ctx),
                )
            }
            DataType::Timestamp => {
                let ref_v = unsafe {
                    ref_entry
                        .downcast::<TimestampType>()
                        .unwrap()
                        .index_unchecked(self.current_row.row)
                };
                let timestamp_offset = prepare_timestamp_offset(n_scalar.as_ref())?;
                self.advance_frame_nullable_range_loop::<I, TimestampType, _>(
                    offset,
                    asc,
                    nulls_first,
                    |cmp_v| {
                        compare_timestamp(cmp_v, ref_v, &timestamp_offset, preceding, &func_ctx)
                    },
                )
            }
            _ => Err(ErrorCode::IllegalDataType(
                "window function `ORDER BY` must use numeric or Date, Timestamp",
            )),
        })
    }

    fn advance_frame_nullable_range_loop<I, A, F>(
        &mut self,
        offset: usize,
        asc: bool,
        nulls_first: bool,
        compare: F,
    ) -> Result<()>
    where
        I: FrameBoundIndex,
        A: AccessType,
        F: Fn(A::ScalarRef<'_>) -> Result<Ordering>,
    {
        let mut bound = I::bound(self);
        let mut finished = false;
        let mut cur_column = None;
        while bound < self.partition_end {
            let cmp_col = cur_column.get_or_insert_with(|| {
                self.entry_at(&bound, offset)
                    .downcast::<NullableType<A>>()
                    .unwrap()
            });

            if let Some(cmp_v) = unsafe { cmp_col.index_unchecked(bound.row) } {
                if I::is_finish(compare(cmp_v)?, asc) {
                    finished = true;
                    break;
                }
            } else if nulls_first {
                if bound.update(self.advance_row(bound)) {
                    cur_column = None
                }
                continue;
            } else {
                finished = true;
                break;
            }

            if bound.update(self.advance_row(bound)) {
                cur_column = None
            }
        }
        I::set_bound(self, bound);
        I::store_state(self, if finished { true } else { self.partition_ended });
        Ok(())
    }
}

enum ProcessorState {
    Consume,
    AddBlock(Option<DataBlock>),
    Output,
}

#[async_trait::async_trait]
impl Processor for TransformWindow {
    fn name(&self) -> String {
        "Transform Window".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            self.release_blocks();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        match self.state {
            ProcessorState::Consume => {
                self.input.set_need_data();
                match (self.input.is_finished(), self.input.has_data()) {
                    (_, true) => {
                        let data = self.input.pull_data().transpose()?;
                        self.state = ProcessorState::AddBlock(data);
                        Ok(Event::Sync)
                    }
                    (false, false) => Ok(Event::NeedData),
                    (true, _) => {
                        // input_is_finished should be set after adding block.
                        self.input_is_finished = true;
                        if self.next_output_block - self.first_block < self.blocks.len() {
                            // There are still some blocks are not output.
                            self.state = ProcessorState::AddBlock(None);
                            Ok(Event::Sync)
                        } else {
                            self.output.finish();
                            self.release_blocks();
                            Ok(Event::Finished)
                        }
                    }
                }
            }
            ProcessorState::Output => {
                let output = self.outputs.pop_front().unwrap();
                self.output.push_data(Ok(output));
                if self.outputs.is_empty() {
                    self.state = ProcessorState::Consume;
                }
                Ok(Event::NeedConsume)
            }
            _ => unreachable!(),
        }
    }

    fn process(&mut self) -> Result<()> {
        if let ProcessorState::AddBlock(data) =
            std::mem::replace(&mut self.state, ProcessorState::Consume)
        {
            self.add_block(data)?;
            self.check_outputs();
            self.state = if self.outputs.is_empty() {
                ProcessorState::Consume
            } else {
                ProcessorState::Output
            };
        } else {
            unreachable!()
        }
        Ok(())
    }
}

/// The number of rows at the start of `rows` of `entry` that equal row `start_row` of `start`, as
/// `ScalarRef` equality decides.
fn leading_entries_eq(
    start: &BlockEntry,
    start_row: usize,
    entry: &BlockEntry,
    rows: Range<usize>,
) -> usize {
    match (start, entry) {
        (BlockEntry::Column(start), BlockEntry::Column(column)) => {
            leading_rows_eq(start, start_row, column, rows)
        }
        _ => {
            let value = unsafe { start.index_unchecked(start_row) };
            rows.take_while(|&i| value == unsafe { entry.index_unchecked(i) })
                .count()
        }
    }
}

/// The number of rows at the start of `rows` of `column` that equal row `start_row` of `start`,
/// as `ScalarRef` equality decides: nulls equal each other, and so do NaNs.
///
/// Strings compare by view, reading their bytes only when the length and the first bytes tie, and
/// numbers, dates and timestamps compare their native values, so no row builds a `ScalarRef`.
fn leading_rows_eq(start: &Column, start_row: usize, column: &Column, rows: Range<usize>) -> usize {
    fn leading_values_eq<T: PartialEq>(start: &[T], start_row: usize, values: &[T]) -> usize {
        let value = &start[start_row];
        values.iter().take_while(|v| *v == value).count()
    }

    match (start, column) {
        (Column::String(start), Column::String(column)) => rows
            .take_while(|&i| StringColumn::equal(column, i, start, start_row))
            .count(),
        (Column::Number(start), Column::Number(column)) => {
            with_number_type!(|NUM_TYPE| match (start, column) {
                (NumberColumn::NUM_TYPE(start), NumberColumn::NUM_TYPE(column)) => {
                    leading_values_eq(start.as_slice(), start_row, &column.as_slice()[rows])
                }
                _ => leading_scalars_eq(
                    &Column::Number(start.clone()),
                    start_row,
                    &Column::Number(column.clone()),
                    rows
                ),
            })
        }
        (Column::Date(start), Column::Date(column)) => {
            leading_values_eq(start.as_slice(), start_row, &column.as_slice()[rows])
        }
        (Column::Timestamp(start), Column::Timestamp(column)) => {
            leading_values_eq(start.as_slice(), start_row, &column.as_slice()[rows])
        }
        (Column::Nullable(start), Column::Nullable(column)) => {
            let validity = column.validity();
            if !start.validity().get_bit(start_row) {
                return rows.take_while(|&i| !validity.get_bit(i)).count();
            }
            // Compare the values first and count the valid rows only among the equal ones, so
            // the validity scan stops where the values change.
            let equal = leading_rows_eq(start.column(), start_row, column.column(), rows.clone());
            (rows.start..rows.start + equal)
                .take_while(|&i| validity.get_bit(i))
                .count()
        }
        (start, column) => leading_scalars_eq(start, start_row, column, rows),
    }
}

fn leading_scalars_eq(
    start: &Column,
    start_row: usize,
    column: &Column,
    rows: Range<usize>,
) -> usize {
    let value = unsafe { start.index_unchecked(start_row) };
    rows.take_while(|&i| value == unsafe { column.index_unchecked(i) })
        .count()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_exception::Result;
    use databend_common_expression::Column;
    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
    use databend_common_expression::block_debug::assert_blocks_eq;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_functions::aggregates::AGGR_REGISTRY;
    use databend_common_pipeline::core::Event;
    use databend_common_pipeline::core::InputPort;
    use databend_common_pipeline::core::OutputPort;
    use databend_common_pipeline::core::Processor;
    use databend_common_pipeline::core::port::connect;
    use databend_common_sql::plans::WindowFuncFrameUnits;

    use super::*;

    fn get_ranking_transform_window(bounds: (FrameBound, FrameBound)) -> Result<TransformWindow> {
        let func = WindowFunctionInfo::DenseRank;
        TransformWindow::try_create_range(
            InputPort::create(),
            OutputPort::create(),
            func,
            vec![],
            vec![WindowSortDesc {
                offset: 0,
                asc: false,
                nulls_first: false,
                is_nullable: false,
            }],
            bounds,
            FunctionContext::default(),
        )
    }

    fn get_transform_window_without_partition(
        _unit: WindowFuncFrameUnits,
        bounds: (FrameBound, FrameBound),
        arg_type: DataType,
    ) -> Result<TransformWindow> {
        let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: &[arg_type],
            distinct: false,
            order_by: &[],
        })?;
        let func = WindowFunctionInfo::Aggregate(agg, vec![0]);
        TransformWindow::try_create_rows(
            InputPort::create(),
            OutputPort::create(),
            func,
            vec![],
            vec![WindowSortDesc {
                offset: 0,
                asc: false,
                nulls_first: false,
                is_nullable: false,
            }],
            bounds,
            FunctionContext::default(),
        )
    }

    fn get_transform_window(
        _unit: WindowFuncFrameUnits,
        bounds: (FrameBound, FrameBound),
        arg_type: DataType,
    ) -> Result<TransformWindow> {
        let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: &[arg_type],
            distinct: false,
            order_by: &[],
        })?;
        let func = WindowFunctionInfo::Aggregate(agg, vec![0]);
        TransformWindow::try_create_rows(
            InputPort::create(),
            OutputPort::create(),
            func,
            vec![0],
            vec![],
            bounds,
            FunctionContext::default(),
        )
    }

    fn get_transform_window_with_data(
        unit: WindowFuncFrameUnits,
        bounds: (FrameBound, FrameBound),
        column: Column,
    ) -> Result<TransformWindow> {
        let data_type = column.data_type();
        let num_rows = column.len();
        let mut transform = get_transform_window(unit, bounds, data_type.clone())?;
        transform.blocks.push_back(WindowBlock {
            block: DataBlock::new_from_columns(vec![column]),
            builder: ColumnBuilder::with_capacity(&data_type, num_rows),
            start_row_index: 0,
        });
        transform.next_block_start_row = num_rows;
        Ok(transform)
    }

    #[test]
    fn test_partition_advance() -> Result<()> {
        {
            let mut transform = get_transform_window_with_data(
                WindowFuncFrameUnits::Rows,
                (FrameBound::CurrentRow, FrameBound::CurrentRow),
                Int32Type::from_data(vec![1, 1, 1]),
            )?;

            transform.advance_partition();

            assert!(!transform.partition_ended);
            assert_eq!(transform.partition_end, RowPtr::new(1, 0));
        }

        {
            let mut transform = get_transform_window_with_data(
                WindowFuncFrameUnits::Rows,
                (FrameBound::CurrentRow, FrameBound::CurrentRow),
                Int32Type::from_data(vec![1, 1, 2]),
            )?;

            transform.advance_partition();

            assert!(transform.partition_ended);
            assert_eq!(transform.partition_end, RowPtr::new(0, 2));
        }
        Ok(())
    }

    #[test]
    fn test_frame_advance() -> Result<()> {
        {
            let mut transform = get_transform_window_with_data(
                WindowFuncFrameUnits::Rows,
                (
                    FrameBound::Following(Some(Scalar::Number(NumberScalar::Int32(4)))),
                    FrameBound::Following(Some(Scalar::Number(NumberScalar::Int32(5)))),
                ),
                Int32Type::from_data(vec![1, 1, 1]),
            )?;

            transform.advance_partition();

            assert!(!transform.partition_ended);
            assert_eq!(transform.partition_end, RowPtr::new(1, 0));

            transform.advance_frame_start()?;
            assert!(!transform.frame_started)
        }

        {
            let mut transform = get_transform_window_with_data(
                WindowFuncFrameUnits::Rows,
                (
                    FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int32(2)))),
                    FrameBound::Following(Some(Scalar::Number(NumberScalar::Int32(5)))),
                ),
                Int32Type::from_data(vec![1, 1, 1]),
            )?;

            transform.advance_partition();
            transform.current_row = RowPtr::new(0, 1);

            assert!(!transform.partition_ended);
            assert_eq!(transform.partition_end, RowPtr::new(1, 0));

            transform.advance_frame_start()?;
            assert!(transform.frame_started);
            assert_eq!(transform.frame_start, RowPtr::new(0, 0));

            transform.advance_frame_end()?;
            assert!(!transform.frame_ended);
        }

        {
            let mut transform = get_transform_window_with_data(
                WindowFuncFrameUnits::Rows,
                (
                    FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int32(2)))),
                    FrameBound::Following(Some(Scalar::Number(NumberScalar::Int32(1)))),
                ),
                Int32Type::from_data(vec![1, 1, 1]),
            )?;

            transform.advance_partition();
            transform.current_row = RowPtr::new(0, 1);
            transform.prev_frame_start = RowPtr::new(0, 0);
            transform.prev_frame_end = RowPtr::new(0, 2);

            assert!(!transform.partition_ended);
            assert_eq!(transform.partition_end, RowPtr::new(1, 0));

            transform.advance_frame_start()?;
            assert!(transform.frame_started);
            assert_eq!(transform.frame_start, RowPtr::new(0, 0));

            transform.advance_frame_end()?;
            assert!(transform.frame_ended);
            assert_eq!(transform.frame_end, RowPtr::new(1, 0));
        }

        {
            let mut transform = get_transform_window_with_data(
                WindowFuncFrameUnits::Rows,
                (FrameBound::Preceding(None), FrameBound::Following(None)),
                Int32Type::from_data(vec![1, 1, 1, 2]),
            )?;

            transform.advance_partition();
            transform.current_row = RowPtr::new(0, 1);
            transform.prev_frame_start = RowPtr::new(0, 0);
            transform.prev_frame_end = RowPtr::new(0, 3);

            assert!(transform.partition_ended);
            assert_eq!(transform.partition_end, RowPtr::new(0, 3));

            transform.advance_frame_start()?;
            assert!(transform.frame_started);
            assert_eq!(transform.frame_start, RowPtr::new(0, 0));

            transform.advance_frame_end()?;
            assert!(transform.frame_ended);
            assert_eq!(transform.frame_end, RowPtr::new(0, 3));
        }

        Ok(())
    }

    #[test]
    fn test_block_release() -> Result<()> {
        // ranking function release early
        {
            let mut transform = get_ranking_transform_window((
                FrameBound::Preceding(None),
                FrameBound::CurrentRow,
            ))?;

            // peer for 3 cross three blocks
            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 3]),
            ])))?;

            transform.check_outputs();
            assert_eq!(transform.blocks.len(), 1);

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![3, 3, 3]),
            ])))?;

            transform.check_outputs();
            assert_eq!(transform.blocks.len(), 1);

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![3, 4, 4]),
            ])))?;

            transform.check_outputs();
            assert_eq!(transform.blocks.len(), 1);

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 1        |",
                    "| 1        | 1        |",
                    "| 1        | 1        |",
                    "| 2        | 2        |",
                    "| 2        | 2        |",
                    "| 3        | 3        |",
                    "| 3        | 3        |",
                    "| 3        | 3        |",
                    "+----------+----------+",
                ],
                &[output],
            );

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 3        |",
                    "| 3        | 3        |",
                    "| 3        | 3        |",
                    "+----------+----------+",
                ],
                &[output],
            );

            transform.input_is_finished = true;
            transform.add_block(None)?;
            transform.check_outputs();
            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 3        |",
                    "| 4        | 4        |",
                    "| 4        | 4        |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        // ranking function release early
        {
            let mut transform = get_ranking_transform_window((
                FrameBound::Preceding(None),
                FrameBound::CurrentRow,
            ))?;

            // peer not cross any blocks
            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1]),
            ])))?;

            transform.check_outputs();
            assert_eq!(transform.blocks.len(), 1);

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![2, 2, 2]),
            ])))?;

            transform.check_outputs();
            assert_eq!(transform.blocks.len(), 1);

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![3, 3, 3]),
            ])))?;

            transform.check_outputs();
            assert_eq!(transform.blocks.len(), 1);

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 1        |",
                    "| 1        | 1        |",
                    "| 1        | 1        |",
                    "+----------+----------+",
                ],
                &[output],
            );

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 2        | 2        |",
                    "| 2        | 2        |",
                    "| 2        | 2        |",
                    "+----------+----------+",
                ],
                &[output],
            );

            transform.input_is_finished = true;
            transform.add_block(None)?;
            transform.check_outputs();
            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 3        |",
                    "| 3        | 3        |",
                    "| 3        | 3        |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        // normal agg function
        {
            let mut transform = get_transform_window_without_partition(
                WindowFuncFrameUnits::Rows,
                (FrameBound::Preceding(None), FrameBound::CurrentRow),
                DataType::Number(NumberDataType::Int32),
            )?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 3]),
            ])))?;

            transform.check_outputs();
            assert_eq!(transform.blocks.len(), 1);

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![3, 4, 4]),
            ])))?;

            transform.check_outputs();
            assert_eq!(transform.blocks.len(), 2);

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 1        |",
                    "| 1        | 2        |",
                    "| 1        | 3        |",
                    "| 2        | 5        |",
                    "| 2        | 7        |",
                    "| 3        | 10       |",
                    "| 3        | 13       |",
                    "| 3        | 16       |",
                    "+----------+----------+",
                ],
                &[output],
            );

            transform.input_is_finished = true;

            transform.add_block(None)?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 19       |",
                    "| 4        | 23       |",
                    "| 4        | 27       |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        Ok(())
    }

    #[test]
    fn test_add_block() -> Result<()> {
        {
            let mut transform = get_transform_window(
                WindowFuncFrameUnits::Rows,
                (FrameBound::Preceding(None), FrameBound::Following(None)),
                DataType::Number(NumberDataType::Int32),
            )?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1]),
            ])))?;

            transform.input_is_finished = true;

            transform.add_block(None)?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        {
            let mut transform = get_transform_window(
                WindowFuncFrameUnits::Rows,
                (FrameBound::Preceding(None), FrameBound::Following(None)),
                DataType::Number(NumberDataType::Int32),
            )?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 3]),
            ])))?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![3, 4, 4]),
            ])))?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "| 2        | 4        |",
                    "| 2        | 4        |",
                    "| 3        | 12       |",
                    "| 3        | 12       |",
                    "| 3        | 12       |",
                    "+----------+----------+",
                ],
                &[output],
            );

            transform.input_is_finished = true;

            transform.add_block(None)?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 12       |",
                    "| 4        | 8        |",
                    "| 4        | 8        |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        {
            let mut transform = get_transform_window(
                WindowFuncFrameUnits::Rows,
                (FrameBound::Preceding(None), FrameBound::Following(None)),
                DataType::Number(NumberDataType::Int32),
            )?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 3]),
            ])))?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![5, 4, 4]),
            ])))?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "| 2        | 4        |",
                    "| 2        | 4        |",
                    "| 3        | 9        |",
                    "| 3        | 9        |",
                    "| 3        | 9        |",
                    "+----------+----------+",
                ],
                &[output],
            );

            transform.input_is_finished = true;

            transform.add_block(None)?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 5        | 5        |",
                    "| 4        | 8        |",
                    "| 4        | 8        |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        {
            let mut transform = get_transform_window(
                WindowFuncFrameUnits::Rows,
                (FrameBound::Preceding(None), FrameBound::Following(None)),
                DataType::Number(NumberDataType::Int32),
            )?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 3]),
            ])))?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![3, 4, 4]),
            ])))?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "| 2        | 4        |",
                    "| 2        | 4        |",
                    "| 3        | 12       |",
                    "| 3        | 12       |",
                    "| 3        | 12       |",
                    "+----------+----------+",
                ],
                &[output],
            );

            transform.input_is_finished = true;

            transform.add_block(None)?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 12       |",
                    "| 4        | 8        |",
                    "| 4        | 8        |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        {
            let mut transform = get_transform_window(
                WindowFuncFrameUnits::Rows,
                (
                    FrameBound::Preceding(None),
                    FrameBound::Following(Some(Scalar::Number(NumberScalar::Int32(1)))),
                ),
                DataType::Number(NumberDataType::Int32),
            )?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 3]),
            ])))?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![3, 4, 4]),
            ])))?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 2        |",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "| 2        | 4        |",
                    "| 2        | 4        |",
                    "| 3        | 6        |",
                    "| 3        | 9        |",
                    "| 3        | 12       |",
                    "+----------+----------+",
                ],
                &[output],
            );

            transform.input_is_finished = true;

            transform.add_block(None)?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 12       |",
                    "| 4        | 8        |",
                    "| 4        | 8        |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        {
            let mut transform = get_transform_window(
                WindowFuncFrameUnits::Rows,
                (
                    FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int32(1)))),
                    FrameBound::Following(Some(Scalar::Number(NumberScalar::Int32(1)))),
                ),
                DataType::Number(NumberDataType::Int32),
            )?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 3]),
            ])))?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![3, 4, 4]),
            ])))?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 2        |",
                    "| 1        | 3        |",
                    "| 1        | 2        |",
                    "| 2        | 4        |",
                    "| 2        | 4        |",
                    "| 3        | 6        |",
                    "| 3        | 9        |",
                    "| 3        | 9        |",
                    "+----------+----------+",
                ],
                &[output],
            );

            transform.input_is_finished = true;

            transform.add_block(None)?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 6        |",
                    "| 4        | 8        |",
                    "| 4        | 8        |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        {
            let mut transform = get_transform_window(
                WindowFuncFrameUnits::Rows,
                (FrameBound::Preceding(None), FrameBound::CurrentRow),
                DataType::Number(NumberDataType::Int32),
            )?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 3]),
            ])))?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![3, 4, 4]),
            ])))?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 1        |",
                    "| 1        | 2        |",
                    "| 1        | 3        |",
                    "| 2        | 2        |",
                    "| 2        | 4        |",
                    "| 3        | 3        |",
                    "| 3        | 6        |",
                    "| 3        | 9        |",
                    "+----------+----------+",
                ],
                &[output],
            );

            transform.input_is_finished = true;

            transform.add_block(None)?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 12       |",
                    "| 4        | 4        |",
                    "| 4        | 8        |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        {
            let mut transform = get_transform_window(
                WindowFuncFrameUnits::Rows,
                (
                    FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int32(1)))),
                    FrameBound::CurrentRow,
                ),
                DataType::Number(NumberDataType::Int32),
            )?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![1, 1, 1, 2, 2, 3, 3, 3]),
            ])))?;

            transform.add_block(Some(DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![3, 4, 4]),
            ])))?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 1        |",
                    "| 1        | 2        |",
                    "| 1        | 2        |",
                    "| 2        | 2        |",
                    "| 2        | 4        |",
                    "| 3        | 3        |",
                    "| 3        | 6        |",
                    "| 3        | 6        |",
                    "+----------+----------+",
                ],
                &[output],
            );

            transform.input_is_finished = true;

            transform.add_block(None)?;

            transform.check_outputs();

            let output = transform.outputs.pop_front().unwrap();

            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 6        |",
                    "| 4        | 4        |",
                    "| 4        | 8        |",
                    "+----------+----------+",
                ],
                &[output],
            );
        }

        Ok(())
    }

    #[allow(clippy::type_complexity)]
    fn get_transform_window_and_ports(
        _unit: WindowFuncFrameUnits,
        bounds: (FrameBound, FrameBound),
    ) -> Result<(Box<dyn Processor>, Arc<InputPort>, Arc<OutputPort>)> {
        let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum",
            params: &[],
            args_type: &[DataType::Number(NumberDataType::Int32)],
            distinct: false,
            order_by: &[],
        })?;
        let func = WindowFunctionInfo::Aggregate(agg, vec![0]);
        let input = InputPort::create();
        let output = OutputPort::create();
        let transform = TransformWindow::try_create_rows(
            input.clone(),
            output.clone(),
            func,
            vec![0],
            vec![],
            bounds,
            FunctionContext::default(),
        )?;

        Ok((Box::new(transform), input, output))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_transform_window() -> Result<()> {
        {
            let upstream_output = OutputPort::create();
            let downstream_input = InputPort::create();
            let (mut transform, input, output) = get_transform_window_and_ports(
                WindowFuncFrameUnits::Rows,
                (
                    FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int32(1)))),
                    FrameBound::Following(Some(Scalar::Number(NumberScalar::Int32(1)))),
                ),
            )?;

            unsafe {
                connect(&input, &upstream_output);
                connect(&downstream_input, &output);
            }

            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::NeedData));
            upstream_output.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
                vec![1, 1, 1, 2, 2, 3, 3, 3],
            )])));

            assert!(matches!(transform.event()?, Event::Sync));
            transform.process()?;

            assert!(matches!(transform.event()?, Event::NeedData));
            upstream_output.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
                vec![3, 4, 4],
            )])));
            upstream_output.finish();

            assert!(matches!(transform.event()?, Event::Sync));
            transform.process()?;

            assert!(matches!(transform.event()?, Event::NeedConsume));
            let block = downstream_input.pull_data().unwrap()?;
            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 2        |",
                    "| 1        | 3        |",
                    "| 1        | 2        |",
                    "| 2        | 4        |",
                    "| 2        | 4        |",
                    "| 3        | 6        |",
                    "| 3        | 9        |",
                    "| 3        | 9        |",
                    "+----------+----------+",
                ],
                &[block],
            );
            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::Sync));
            transform.process()?;

            assert!(matches!(transform.event()?, Event::NeedConsume));
            let block = downstream_input.pull_data().unwrap()?;
            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 3        | 6        |",
                    "| 4        | 8        |",
                    "| 4        | 8        |",
                    "+----------+----------+",
                ],
                &[block],
            );
            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::Finished));
        }

        {
            let upstream_output = OutputPort::create();
            let downstream_input = InputPort::create();
            let (mut transform, input, output) = get_transform_window_and_ports(
                WindowFuncFrameUnits::Rows,
                (FrameBound::Preceding(None), FrameBound::Following(None)),
            )?;

            unsafe {
                connect(&input, &upstream_output);
                connect(&downstream_input, &output);
            }

            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::NeedData));
            upstream_output.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
                vec![1, 1, 1],
            )])));

            assert!(matches!(transform.event()?, Event::Sync));
            transform.process()?;

            assert!(matches!(transform.event()?, Event::NeedData));
            upstream_output.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
                vec![1, 1, 1],
            )])));

            assert!(matches!(transform.event()?, Event::Sync));
            transform.process()?;

            assert!(matches!(transform.event()?, Event::NeedData));
            upstream_output.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
                vec![1, 1, 1],
            )])));
            upstream_output.finish();

            assert!(matches!(transform.event()?, Event::Sync));
            transform.process()?;

            assert!(matches!(transform.event()?, Event::Sync));
            transform.process()?;

            assert!(matches!(transform.event()?, Event::NeedConsume));
            let block = downstream_input.pull_data().unwrap()?;
            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 9        |",
                    "| 1        | 9        |",
                    "| 1        | 9        |",
                    "+----------+----------+",
                ],
                &[block],
            );
            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::NeedConsume));
            let block = downstream_input.pull_data().unwrap()?;
            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 9        |",
                    "| 1        | 9        |",
                    "| 1        | 9        |",
                    "+----------+----------+",
                ],
                &[block],
            );
            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::NeedConsume));
            let block = downstream_input.pull_data().unwrap()?;
            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 9        |",
                    "| 1        | 9        |",
                    "| 1        | 9        |",
                    "+----------+----------+",
                ],
                &[block],
            );
            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::Finished));
        }

        {
            let upstream_output = OutputPort::create();
            let downstream_input = InputPort::create();
            let (mut transform, input, output) = get_transform_window_and_ports(
                WindowFuncFrameUnits::Rows,
                (
                    FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int32(3)))),
                    FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int32(1)))),
                ),
            )?;

            unsafe {
                connect(&input, &upstream_output);
                connect(&downstream_input, &output);
            }

            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::NeedData));
            upstream_output.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
                vec![1, 1, 1],
            )])));

            assert!(matches!(transform.event()?, Event::Sync));
            transform.process()?;

            assert!(matches!(transform.event()?, Event::NeedConsume));
            let block = downstream_input.pull_data().unwrap()?;
            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | NULL     |",
                    "| 1        | 1        |",
                    "| 1        | 2        |",
                    "+----------+----------+",
                ],
                &[block],
            );
            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::NeedData));
            upstream_output.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
                vec![1, 1, 1],
            )])));

            assert!(matches!(transform.event()?, Event::Sync));
            transform.process()?;

            assert!(matches!(transform.event()?, Event::NeedConsume));
            let block = downstream_input.pull_data().unwrap()?;
            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "+----------+----------+",
                ],
                &[block],
            );
            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::NeedData));
            upstream_output.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
                vec![1, 1, 1],
            )])));
            upstream_output.finish();

            assert!(matches!(transform.event()?, Event::Sync));
            transform.process()?;

            assert!(matches!(transform.event()?, Event::NeedConsume));
            let block = downstream_input.pull_data().unwrap()?;
            assert_blocks_eq(
                vec![
                    "+----------+----------+",
                    "| Column 0 | Column 1 |",
                    "+----------+----------+",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "| 1        | 3        |",
                    "+----------+----------+",
                ],
                &[block],
            );
            downstream_input.set_need_data();

            assert!(matches!(transform.event()?, Event::Finished));
        }

        Ok(())
    }

    /// Checks `leading_entries_eq` against comparing `ScalarRef`s, from every start row over
    /// every range, with the start row in a column of its own.
    fn assert_leading_eq_matches_scalars(column: &Column) {
        let other = column.clone();
        let entries = [
            BlockEntry::Column(column.clone()),
            BlockEntry::Const(
                unsafe { column.index_unchecked(0) }.to_owned(),
                column.data_type(),
                column.len(),
            ),
        ];
        for start_row in 0..column.len() {
            let value = unsafe { other.index_unchecked(start_row) };
            for begin in 0..=column.len() {
                for entry in &entries {
                    let expected = (begin..column.len())
                        .take_while(|&i| value == unsafe { entry.index_unchecked(i) })
                        .count();
                    let actual = leading_entries_eq(
                        &BlockEntry::Column(other.clone()),
                        start_row,
                        entry,
                        begin..column.len(),
                    );
                    assert_eq!(
                        actual, expected,
                        "start {start_row}, rows {begin}.., {entry:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_leading_rows_eq_matches_scalars() {
        use databend_common_column::bitmap::Bitmap;
        use databend_common_expression::types::DateType;
        use databend_common_expression::types::Float64Type;
        use databend_common_expression::types::StringType;

        let strings = StringType::from_data(vec![
            "",
            "",
            "\0",
            "abcd",
            "abcd",
            "abcd\0",
            "abcdefghijkl",
            "abcdefghijkl",
            "abcdefghijklm",
            "https://www.example.com/a",
            "https://www.example.com/a",
            "https://www.example.com/b",
        ]);
        assert_leading_eq_matches_scalars(&strings);
        assert_leading_eq_matches_scalars(&Int32Type::from_data(vec![1, 1, 2, 2, 2, 3, 1]));
        // NaNs equal each other, and -0.0 equals 0.0.
        assert_leading_eq_matches_scalars(&Float64Type::from_data(vec![
            f64::NAN,
            f64::NAN,
            0.0,
            -0.0,
            1.0,
        ]));
        assert_leading_eq_matches_scalars(&DateType::from_data(vec![7, 7, 8]));
        // Nulls equal each other, whatever value sits under them.
        let validity: Bitmap = [true, true, false, false, true, false, true]
            .into_iter()
            .collect();
        assert_leading_eq_matches_scalars(
            &StringType::from_data(vec!["a", "a", "a", "b", "b", "b", "b"])
                .wrap_nullable(Some(validity.clone())),
        );
        assert_leading_eq_matches_scalars(
            &Int32Type::from_data(vec![1, 1, 1, 2, 2, 2, 2]).wrap_nullable(Some(validity)),
        );
    }

    /// Runs `row_number() OVER (PARTITION BY <every column>)` over `blocks`.
    fn run_row_number(blocks: Vec<DataBlock>) -> Result<Vec<u64>> {
        let partition_by = (0..blocks[0].num_columns()).collect();
        let input = InputPort::create();
        let output = OutputPort::create();
        let mut transform = TransformWindow::try_create_rows(
            input.clone(),
            output.clone(),
            WindowFunctionInfo::RowNumber,
            partition_by,
            vec![],
            (FrameBound::Preceding(None), FrameBound::CurrentRow),
            FunctionContext::default(),
        )?;
        let upstream = OutputPort::create();
        let downstream = InputPort::create();
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        downstream.set_need_data();
        let mut blocks = blocks.into_iter();
        let mut numbers = Vec::new();
        loop {
            match transform.event()? {
                Event::NeedData => match blocks.next() {
                    Some(block) => upstream.push_data(Ok(block)),
                    None => upstream.finish(),
                },
                Event::Sync => transform.process()?,
                Event::NeedConsume => {
                    let block = downstream.pull_data().unwrap()?;
                    let column = block.get_last_column();
                    for row in 0..column.len() {
                        let ScalarRef::Number(NumberScalar::UInt64(n)) =
                            (unsafe { column.index_unchecked(row) })
                        else {
                            unreachable!()
                        };
                        numbers.push(n);
                    }
                    downstream.set_need_data();
                }
                Event::Finished => return Ok(numbers),
                Event::Async => unreachable!(),
            }
        }
    }

    /// Partitions that span blocks, end inside a block, and are ended by either partition
    /// column, including nullable string keys, against numbering the rows directly.
    #[test]
    fn test_row_number_over_multi_column_partitions() -> Result<()> {
        use databend_common_column::bitmap::Bitmap;
        use databend_common_expression::types::StringType;

        // Sorted by (tenant, key); runs of different lengths, so some partitions are longer
        // than a block and some end after one row.
        let mut rows: Vec<(i32, Option<String>)> = Vec::new();
        for tenant in 0..3 {
            for key in 0..12 {
                let run = [1, 2, 7, 40][(tenant * 12 + key) % 4];
                let value = (key % 5 != 0).then(|| format!("https://example.com/{key:02}"));
                rows.extend(std::iter::repeat_n((tenant as i32, value), run));
            }
        }
        let mut expected = Vec::with_capacity(rows.len());
        for (i, row) in rows.iter().enumerate() {
            let n = if i > 0 && rows[i - 1] == *row {
                expected[i - 1] + 1
            } else {
                1
            };
            expected.push(n);
        }

        for block_rows in [1, 3, 16, 64, rows.len()] {
            let blocks = rows
                .chunks(block_rows)
                .map(|chunk| {
                    let tenants = Int32Type::from_data(chunk.iter().map(|r| r.0));
                    let validity: Bitmap = chunk.iter().map(|r| r.1.is_some()).collect();
                    let keys = StringType::from_data(
                        chunk
                            .iter()
                            .map(|r| r.1.clone().unwrap_or_default())
                            .collect::<Vec<_>>(),
                    )
                    .wrap_nullable(Some(validity));
                    DataBlock::new_from_columns(vec![tenants, keys])
                })
                .collect();
            assert_eq!(run_row_number(blocks)?, expected, "block rows {block_rows}");
        }
        Ok(())
    }

    /// Drives `TransformWindow` over chunked blocks and collects the output window column scalars.
    fn run_sliding_transform(
        blocks: Vec<DataBlock>,
        agg_name: &str,
        arg_offset: usize,
        partition_by: Vec<usize>,
        order_by: Vec<WindowSortDesc>,
        is_range: bool,
        bounds: (FrameBound, FrameBound),
    ) -> Result<Vec<Scalar>> {
        let arg_type = blocks[0].get_by_offset(arg_offset).data_type();
        let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: agg_name,
            params: &[],
            args_type: &[arg_type],
            distinct: false,
            order_by: &[],
        })?;
        let func = WindowFunctionInfo::Aggregate(agg, vec![arg_offset]);
        let input = InputPort::create();
        let output = OutputPort::create();
        let mut transform = if is_range {
            TransformWindow::try_create_range(
                input.clone(),
                output.clone(),
                func,
                partition_by,
                order_by,
                bounds,
                FunctionContext::default(),
            )?
        } else {
            TransformWindow::try_create_rows(
                input.clone(),
                output.clone(),
                func,
                partition_by,
                order_by,
                bounds,
                FunctionContext::default(),
            )?
        };
        let upstream = OutputPort::create();
        let downstream = InputPort::create();
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        downstream.set_need_data();
        let mut blocks = blocks.into_iter();
        let mut out = Vec::new();
        loop {
            match transform.event()? {
                Event::NeedData => match blocks.next() {
                    Some(block) => upstream.push_data(Ok(block)),
                    None => upstream.finish(),
                },
                Event::Sync => transform.process()?,
                Event::NeedConsume => {
                    let block = downstream.pull_data().unwrap()?;
                    let col = block.get_last_column();
                    for row in 0..col.len() {
                        out.push(unsafe { col.index_unchecked(row) }.to_owned());
                    }
                    downstream.set_need_data();
                }
                Event::Finished => return Ok(out),
                Event::Async => unreachable!(),
            }
        }
    }

    #[test]
    fn test_sliding_window_multi_partition_rows_and_range_block_sizes() -> Result<()> {
        use databend_common_column::bitmap::Bitmap;
        use databend_common_expression::types::Int64Type;

        // Multi-partition dataset spanning >128 rows in partition 1, 1 row in partition 2,
        // and nullable order keys with NULLS FIRST in partition 3.
        let mut rows: Vec<(i32, Option<i64>, Option<i64>)> = Vec::new();
        for i in 0..145i64 {
            let order_key = Some(if i % 9 == 0 { (i / 9) * 20 } else { i });
            let val = (i % 7 != 0).then_some(((i * 37) % 53) - 25);
            rows.push((1, order_key, val));
        }
        // Sort partition 1 by order_key ascending.
        rows.sort_by_key(|r| (r.0, r.1));
        rows.push((2, Some(10), Some(99)));
        // Partition 3: NULLS FIRST followed by sparse keys with peer groups.
        for v in [None, Some(5), Some(5)] {
            rows.push((3, None, v));
        }
        for (k, v) in [
            (0, Some(10)),
            (0, None),
            (1, Some(-4)),
            (20, Some(7)),
            (21, Some(3)),
            (50, None),
            (50, None),
        ] {
            rows.push((3, Some(k), v));
        }

        let make_blocks = |chunk_size: usize| -> Vec<DataBlock> {
            rows.chunks(chunk_size)
                .map(|chunk| {
                    let parts = Int32Type::from_data(chunk.iter().map(|r| r.0));
                    let ord_valid: Bitmap = chunk.iter().map(|r| r.1.is_some()).collect();
                    let ords = Int64Type::from_data(chunk.iter().map(|r| r.1.unwrap_or_default()))
                        .wrap_nullable(Some(ord_valid));
                    let val_valid: Bitmap = chunk.iter().map(|r| r.2.is_some()).collect();
                    let vals = Int64Type::from_data(chunk.iter().map(|r| r.2.unwrap_or_default()))
                        .wrap_nullable(Some(val_valid));
                    DataBlock::new_from_columns(vec![parts, ords, vals])
                })
                .collect()
        };

        // Compute brute-force expected min/max/sum for ROWS and RANGE frames.
        let part_ranges = |p: i32| -> (usize, usize) {
            let s = rows.iter().position(|r| r.0 == p).unwrap();
            let e = rows.iter().rposition(|r| r.0 == p).unwrap() + 1;
            (s, e)
        };

        let brute_rows = |start_off: isize, end_off: Option<isize>, agg: &str| -> Vec<Scalar> {
            let mut res = Vec::with_capacity(rows.len());
            for (idx, row) in rows.iter().enumerate() {
                let (ps, pe) = part_ranges(row.0);
                let rel = (idx - ps) as isize;
                let fs = (rel + start_off).max(0) as usize + ps;
                let fe = match end_off {
                    Some(off) => {
                        let e = rel + off + 1;
                        if e <= 0 {
                            ps
                        } else {
                            (ps + e as usize).min(pe)
                        }
                    }
                    None => pe,
                };
                let slice = if fs < fe { &rows[fs..fe] } else { &[] };
                let vals = slice.iter().filter_map(|r| r.2);
                let scalar = match agg {
                    "min" => vals
                        .min()
                        .map_or(Scalar::Null, |v| Scalar::Number(NumberScalar::Int64(v))),
                    "max" => vals
                        .max()
                        .map_or(Scalar::Null, |v| Scalar::Number(NumberScalar::Int64(v))),
                    "sum" => {
                        let mut seen = false;
                        let mut acc = 0i64;
                        for v in vals {
                            seen = true;
                            acc += v;
                        }
                        if seen {
                            Scalar::Number(NumberScalar::Int64(acc))
                        } else {
                            Scalar::Null
                        }
                    }
                    _ => unreachable!(),
                };
                res.push(scalar);
            }
            res
        };

        for agg in ["min", "max", "sum"] {
            let expected_130 = brute_rows(-130, Some(0), agg);
            let expected_suffix = brute_rows(0, None, agg);
            let expected_empty = brute_rows(5, Some(2), agg);
            for block_rows in [1, 3, 17, 64] {
                assert_eq!(
                    run_sliding_transform(
                        make_blocks(block_rows),
                        agg,
                        2,
                        vec![0],
                        vec![],
                        false,
                        (
                            FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int64(130)))),
                            FrameBound::CurrentRow,
                        ),
                    )?,
                    expected_130,
                    "ROWS 130 PRECEDING..CURRENT ROW agg={agg} block_rows={block_rows}"
                );
                assert_eq!(
                    run_sliding_transform(
                        make_blocks(block_rows),
                        agg,
                        2,
                        vec![0],
                        vec![],
                        false,
                        (FrameBound::CurrentRow, FrameBound::Following(None)),
                    )?,
                    expected_suffix,
                    "ROWS CURRENT ROW..UNBOUNDED FOLLOWING agg={agg} block_rows={block_rows}"
                );
                assert_eq!(
                    run_sliding_transform(
                        make_blocks(block_rows),
                        agg,
                        2,
                        vec![0],
                        vec![],
                        false,
                        (
                            FrameBound::Following(Some(Scalar::Number(NumberScalar::Int64(5)))),
                            FrameBound::Following(Some(Scalar::Number(NumberScalar::Int64(2)))),
                        ),
                    )?,
                    expected_empty,
                    "ROWS empty frame agg={agg} block_rows={block_rows}"
                );
            }

            // RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING with NULLS FIRST: verify block-size invariance
            // and exact match against brute-force range semantics.
            let mut expected_range = Vec::with_capacity(rows.len());
            for row in &rows {
                let (ps, pe) = part_ranges(row.0);
                let vals = rows[ps..pe]
                    .iter()
                    .filter(|r| match (row.1, r.1) {
                        (None, None) => true,
                        (Some(cur), Some(other)) => other >= cur - 5 && other <= cur + 5,
                        _ => false,
                    })
                    .filter_map(|r| r.2);
                let scalar = match agg {
                    "min" => vals
                        .min()
                        .map_or(Scalar::Null, |v| Scalar::Number(NumberScalar::Int64(v))),
                    "max" => vals
                        .max()
                        .map_or(Scalar::Null, |v| Scalar::Number(NumberScalar::Int64(v))),
                    "sum" => {
                        let mut seen = false;
                        let mut acc = 0i64;
                        for v in vals {
                            seen = true;
                            acc += v;
                        }
                        if seen {
                            Scalar::Number(NumberScalar::Int64(acc))
                        } else {
                            Scalar::Null
                        }
                    }
                    _ => unreachable!(),
                };
                expected_range.push(scalar);
            }

            let order_desc = vec![WindowSortDesc {
                offset: 1,
                asc: true,
                nulls_first: true,
                is_nullable: true,
            }];
            for block_rows in [1, 3, 17, 64] {
                assert_eq!(
                    run_sliding_transform(
                        make_blocks(block_rows),
                        agg,
                        2,
                        vec![0],
                        order_desc.clone(),
                        true,
                        (
                            FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int64(5)))),
                            FrameBound::Following(Some(Scalar::Number(NumberScalar::Int64(5)))),
                        ),
                    )?,
                    expected_range,
                    "RANGE 5 PRECEDING..5 FOLLOWING agg={agg} block_rows={block_rows}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_sliding_transform_releases_buffers_on_finish() -> Result<()> {
        use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
        use databend_common_expression::types::Int64Type;
        use databend_common_expression::types::StringType;
        use databend_common_functions::aggregates::AGGR_REGISTRY;

        use crate::processors::transforms::window::window_function::WindowAggregateImpl;

        let rows = 256usize;
        let make_block = || {
            DataBlock::new_from_columns(vec![
                Int64Type::from_data((0..rows as i64).collect::<Vec<_>>()),
                StringType::from_data((0..rows).map(|i| format!("v_{i}")).collect::<Vec<_>>()),
            ])
        };

        for (agg_name, arg_type, arg_offset, early_finish) in [
            ("min", DataType::Number(NumberDataType::Int64), 0, false),
            ("min", DataType::Number(NumberDataType::Int64), 0, true),
            ("sum", DataType::Number(NumberDataType::Int64), 0, false),
            ("sum", DataType::Number(NumberDataType::Int64), 0, true),
            ("min", DataType::String, 1, false),
            ("min", DataType::String, 1, true),
        ] {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name: agg_name,
                params: &[],
                args_type: &[arg_type],
                distinct: false,
                order_by: &[],
            })?;
            let input = InputPort::create();
            let output = OutputPort::create();
            let mut transform = TransformWindow::try_create_rows(
                input.clone(),
                output.clone(),
                WindowFunctionInfo::Aggregate(agg, vec![arg_offset]),
                vec![],
                vec![],
                (FrameBound::CurrentRow, FrameBound::Following(None)),
                FunctionContext::default(),
            )?;

            let upstream = OutputPort::create();
            let downstream = InputPort::create();
            unsafe {
                connect(&input, &upstream);
                connect(&downstream, &output);
            }
            downstream.set_need_data();

            let mut sent = false;
            loop {
                match transform.event()? {
                    Event::NeedData => {
                        if !sent {
                            upstream.push_data(Ok(make_block()));
                            sent = true;
                        } else {
                            upstream.finish();
                        }
                    }
                    Event::Sync => {
                        transform.process()?;
                        if early_finish && sent {
                            downstream.finish();
                        }
                    }
                    Event::NeedConsume => {
                        let _ = downstream.pull_data();
                        downstream.set_need_data();
                    }
                    Event::Finished => break,
                    Event::Async => unreachable!(),
                }
            }

            assert!(transform.blocks.is_empty());
            assert!(transform.outputs.is_empty());
            match &transform.func {
                WindowFunctionImpl::Aggregate(WindowAggregateImpl::BitmaskRmq(rmq)) => {
                    assert_eq!(rmq.heap_capacities(), (0, 0, 0));
                }
                WindowFunctionImpl::Aggregate(WindowAggregateImpl::MinMaxDeque(deque)) => {
                    assert_eq!(deque.deque_len_and_capacity(), (0, 0));
                }
                WindowFunctionImpl::Aggregate(WindowAggregateImpl::TwoStack(ts)) => {
                    assert_eq!(ts.heap_capacity(), 0);
                }
                _ => panic!("expected sliding aggregate implementation for {agg_name}"),
            }
        }
        Ok(())
    }

    #[test]
    fn test_compute_on_frame_rejects_non_monotonic_bounds() -> Result<()> {
        use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
        use databend_common_expression::types::Int64Type;
        use databend_common_expression::types::StringType;
        use databend_common_functions::aggregates::AGGR_REGISTRY;

        let make_block = || {
            DataBlock::new_from_columns(vec![
                Int64Type::from_data((0..8i64).collect::<Vec<_>>()),
                StringType::from_data((0..8).map(|i| format!("v_{i}")).collect::<Vec<_>>()),
            ])
        };

        let cases = [
            // SingleState (UNBOUNDED PRECEDING)
            (
                "sum",
                DataType::Number(NumberDataType::Int64),
                0usize,
                (FrameBound::Preceding(None), FrameBound::CurrentRow),
            ),
            // BitmaskRmq
            (
                "min",
                DataType::Number(NumberDataType::Int64),
                0usize,
                (
                    FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int64(2)))),
                    FrameBound::CurrentRow,
                ),
            ),
            // MinMaxDeque
            (
                "min",
                DataType::String,
                1usize,
                (
                    FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int64(2)))),
                    FrameBound::CurrentRow,
                ),
            ),
            // TwoStack
            (
                "sum",
                DataType::Number(NumberDataType::Int64),
                0usize,
                (
                    FrameBound::Preceding(Some(Scalar::Number(NumberScalar::Int64(2)))),
                    FrameBound::CurrentRow,
                ),
            ),
        ];

        for (agg_name, arg_type, arg_offset, bounds) in cases {
            let agg = AGGR_REGISTRY.resolve(RawAggregateCall {
                name: agg_name,
                params: &[],
                args_type: &[arg_type],
                distinct: false,
                order_by: &[],
            })?;
            let mut transform = TransformWindow::try_create_rows(
                InputPort::create(),
                OutputPort::create(),
                WindowFunctionInfo::Aggregate(agg, vec![arg_offset]),
                vec![],
                vec![],
                bounds,
                FunctionContext::default(),
            )?;

            let block = make_block();
            let num_rows = block.num_rows();
            transform.blocks.push_back(WindowBlock {
                builder: ColumnBuilder::with_capacity(&transform.func.return_type()?, num_rows),
                block,
                start_row_index: 0,
            });
            transform.next_block_start_row = num_rows;
            transform.partition_start = RowPtr::new(0, 0);
            transform.partition_end = RowPtr::new(0, num_rows);
            transform.frame_started = true;
            transform.frame_ended = true;

            // Advance cleanly to [2, 5).
            for (ps, pe, s, e) in [(0, 0, 0, 3), (0, 3, 1, 4), (1, 4, 2, 5)] {
                transform.prev_frame_start = RowPtr::new(0, ps);
                transform.prev_frame_end = RowPtr::new(0, pe);
                transform.frame_start = RowPtr::new(0, s);
                transform.frame_end = RowPtr::new(0, e);
                transform.compute_on_frame()?;
            }

            // 1. frame_start regresses: [2, 5) -> [1, 5)
            transform.prev_frame_start = RowPtr::new(0, 2);
            transform.prev_frame_end = RowPtr::new(0, 5);
            transform.frame_start = RowPtr::new(0, 1);
            transform.frame_end = RowPtr::new(0, 5);
            let err = transform.compute_on_frame().unwrap_err();
            assert_eq!(err.code(), ErrorCode::INTERNAL);

            // 2. frame_end regresses: [2, 5) -> [2, 4)
            transform.frame_start = RowPtr::new(0, 2);
            transform.frame_end = RowPtr::new(0, 4);
            let err = transform.compute_on_frame().unwrap_err();
            assert_eq!(err.code(), ErrorCode::INTERNAL);

            // 3. inverted frame: [4, 3)
            transform.frame_start = RowPtr::new(0, 4);
            transform.frame_end = RowPtr::new(0, 3);
            let err = transform.compute_on_frame().unwrap_err();
            assert_eq!(err.code(), ErrorCode::INTERNAL);
        }
        Ok(())
    }
}
