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

use core::ops::Range;

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::Result;

use super::row_selection::RowSelection;
use super::row_selection::SelectionVisitor;
use crate::Column;
use crate::ColumnBuilder;
use crate::DataBlock;
use crate::TakeIndex;
use crate::types::binary::BinaryColumn;
use crate::types::string::StringColumn;
use crate::types::*;

impl DataBlock {
    // Generate a new `DataBlock` by the specified indices ranges.
    // ranges already cover most data
    pub fn take_ranges(self, ranges: &[Range<u32>], num_rows: usize) -> Result<DataBlock> {
        debug_assert_eq!(
            ranges
                .iter()
                .map(|range| range.end - range.start)
                .sum::<u32>() as usize,
            num_rows
        );

        RangeSelection::visitor(ranges, num_rows, false).select_block(&self)
    }

    pub fn merge_indices_to_ranges(indices: &[u32]) -> Vec<Range<u32>> {
        debug_assert!(indices.is_sorted());
        let mut ranges: Vec<Range<u32>> = Vec::with_capacity(indices.len() / 2);
        for &index in indices {
            if let Some(cur) = ranges.last_mut()
                && cur.end == index
            {
                cur.end += 1;
            } else {
                ranges.push(index..index + 1)
            }
        }
        ranges
    }
}

/// The rows of `ranges`, in their order. Each range is copied at once.
pub(super) struct RangeSelection<'a> {
    ranges: &'a [Range<u32>],
    num_rows: usize,
    /// Copies `String` values instead of sharing the data buffers.
    optimize_size: bool,
}

impl<'a> RangeSelection<'a> {
    pub(super) fn visitor(
        ranges: &'a [Range<u32>],
        num_rows: usize,
        optimize_size: bool,
    ) -> SelectionVisitor<Self> {
        SelectionVisitor::from_selection(Self {
            ranges,
            num_rows,
            optimize_size,
        })
    }
}

impl RowSelection for RangeSelection<'_> {
    fn num_rows(&self) -> usize {
        self.num_rows
    }

    fn rows(&self) -> impl Iterator<Item = usize> + '_ {
        self.ranges.iter().flat_map(TakeIndex::iter)
    }

    fn copies_strings(&self, _column: &StringColumn) -> bool {
        self.optimize_size
    }

    fn select_values<T: Copy>(&self, values: &[T]) -> Vec<T> {
        let mut out = Vec::with_capacity(self.num_rows);
        for range in self.ranges {
            range.take_primitive_types(values, &mut out);
        }
        out
    }

    fn select_bits(&self, bitmap: &Bitmap) -> Bitmap {
        let mut builder = MutableBitmap::with_capacity(self.num_rows);
        let (src, offset) = (bitmap.values(), bitmap.offset());
        for range in self.ranges {
            let (start, end) = (range.start as usize, range.end as usize);
            builder.append_packed_range(start + offset..end + offset, src);
        }
        builder.into()
    }

    /// Copies the bytes and the shifted offsets of each range at once.
    fn select_binary(&self, column: &BinaryColumn) -> BinaryColumn {
        let offsets = column.offsets().as_slice();
        let bytes = column.data().as_slice();
        let data_len = self
            .ranges
            .iter()
            .map(|range| (offsets[range.end as usize] - offsets[range.start as usize]) as usize)
            .sum();

        let mut data = Vec::with_capacity(data_len);
        let mut new_offsets = Vec::with_capacity(self.num_rows + 1);
        new_offsets.push(0);
        for range in self.ranges {
            let (start, end) = (range.start as usize, range.end as usize);
            let (first, last) = (offsets[start], offsets[end]);
            let base = data.len() as u64;
            data.extend_from_slice(&bytes[first as usize..last as usize]);
            if end - start == 1 {
                new_offsets.push(data.len() as u64);
            } else {
                new_offsets.extend(
                    offsets[start + 1..=end]
                        .iter()
                        .map(|offset| base + (offset - first)),
                );
            }
        }
        BinaryColumn::new(data.into(), new_offsets.into())
    }

    fn select_typed<T: ValueType>(&self, column: &T::Column, data_type: &DataType) -> Column {
        let mut builder = ColumnBuilder::with_capacity(data_type, self.num_rows);
        let mut inner_builder = T::downcast_builder(&mut builder);
        for range in self.ranges {
            let (start, end) = (range.start as usize, range.end as usize);
            match end - start {
                1 => inner_builder.push_item(unsafe { T::index_column_unchecked(column, start) }),
                _ => inner_builder.append_column(&T::slice_column(column, start..end)),
            }
        }
        drop(inner_builder);
        builder.build()
    }
}
