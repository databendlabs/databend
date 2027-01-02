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

use std::cmp::Ordering;
use std::ops::Range;

use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_exception::Result;
use memchr::memchr;

use crate::LimitType;
use crate::SortColumnDescription;
use crate::types::AnyType;
use crate::types::DataType;
use crate::types::Decimal;
use crate::types::DecimalSize;
use crate::types::NullableColumn;
use crate::types::Number;
use crate::types::StringColumn;
use crate::types::ValueType;
use crate::visitor::ValueVisitor;

pub struct SortCompare {
    rows: usize,
    limit: LimitType,
    permutation: Vec<u32>,
    ordering_descs: Vec<SortColumnDescription>,
    current_column_index: usize,
    validity: Option<Bitmap>,
    equality_index: Vec<u8>,
    force_equality: bool,
}

impl SortCompare {
    pub fn new(ordering_descs: Vec<SortColumnDescription>, rows: usize, limit: LimitType) -> Self {
        let equality_index =
            if ordering_descs.len() == 1 && !matches!(limit, LimitType::LimitRank(_)) {
                vec![]
            } else {
                vec![1; rows as _]
            };
        Self {
            rows,
            limit,
            permutation: (0..rows as u32).collect(),
            ordering_descs,
            current_column_index: 0,
            validity: None,
            equality_index,
            force_equality: matches!(limit, LimitType::LimitRank(_)),
        }
    }

    pub fn with_force_equality(ordering_descs: Vec<SortColumnDescription>, rows: usize) -> Self {
        Self {
            rows,
            limit: LimitType::None,
            permutation: (0..rows as u32).collect(),
            ordering_descs,
            current_column_index: 0,
            validity: None,
            equality_index: vec![1; rows as _],
            force_equality: true,
        }
    }

    fn need_update_equality_index(&self) -> bool {
        self.force_equality || self.current_column_index != self.ordering_descs.len() - 1
    }

    pub fn increment_column_index(&mut self) {
        self.current_column_index += 1;
    }

    pub fn update_permutation_by<C>(&mut self, validity: Option<Bitmap>, compare: C)
    where C: Fn(u32, u32) -> Ordering + Copy {
        self.validity = validity;
        self.sort_by_dyn(&mut |&a, &b| compare(a, b));
    }

    pub fn take_permutation(mut self) -> Vec<u32> {
        match self.limit {
            LimitType::None => self.permutation,
            LimitType::LimitRows(rows) => {
                self.permutation.truncate(rows);
                self.permutation
            }
            LimitType::LimitRank(rank_number) => {
                let mut unique_count = 0;

                let mut start = 0;
                // the index of last zero sign
                let mut zero_index: isize = -1;
                while start < self.rows {
                    // Find the first occurrence of 1 in the equality_index using memchr
                    if let Some(pos) = memchr(1, &self.equality_index[start..self.rows]) {
                        start += pos;
                    } else {
                        start = self.rows;
                    }
                    unique_count += (start as isize - zero_index) as usize;

                    if unique_count > rank_number {
                        start -= unique_count - rank_number;
                        break;
                    }

                    if start == self.rows {
                        break;
                    }

                    // Find the first occurrence of 0 after the start position using memchr
                    if let Some(pos) = memchr(0, &self.equality_index[start..self.rows]) {
                        start += pos;
                    } else {
                        start = self.rows;
                    }
                    if unique_count == rank_number {
                        break;
                    }
                    zero_index = start as _;
                }

                self.permutation.truncate(start);
                self.permutation
            }
        }
    }

    /// Partition `self.permutation[range]` in-place so NULL indices sit at the front (if
    /// `nulls_first`) or back (otherwise), returning the subrange of valid indices to sort.
    /// Doing this once in O(n) avoids checking the validity bitmap on every O(n log n)
    /// comparison and eliminates separate nullable sort monomorphizations.
    fn partition_nulls(
        &mut self,
        valids: &Bitmap,
        nulls_first: bool,
        range: Range<usize>,
    ) -> Range<usize> {
        let slice = &mut self.permutation[range.start..range.end];
        let mut left = 0;
        let mut right = slice.len();
        if nulls_first {
            while left < right {
                if !valids.get_bit(slice[left] as usize) {
                    left += 1;
                } else {
                    right -= 1;
                    slice.swap(left, right);
                }
            }
            (range.start + left)..range.end
        } else {
            while left < right {
                if valids.get_bit(slice[left] as usize) {
                    left += 1;
                } else {
                    right -= 1;
                    slice.swap(left, right);
                }
            }
            range.start..(range.start + left)
        }
    }

    fn do_inner_sort_dyn(
        &mut self,
        cmp: &mut dyn FnMut(&u32, &u32) -> Ordering,
        range: Range<usize>,
    ) {
        if range.len() <= 1 {
            return;
        }
        let limit = self.limit.limit_rows(self.rows);
        if limit <= range.start {
            return;
        }
        let permutations = &mut self.permutation[range.start..range.end];
        if limit < range.end {
            let (p, _, _) = permutations.select_nth_unstable_by(limit - range.start, &mut *cmp);
            p.sort_unstable_by(&mut *cmp);
        } else {
            permutations.sort_unstable_by(&mut *cmp);
        }
    }

    /// Sort `range` using a single ascending comparator `cmp`, reusing the same
    /// monomorphization for both ascending and descending full sorts via `reverse()`.
    fn sort_range_asc<C>(&mut self, asc: bool, mut cmp: C, range: Range<usize>)
    where C: FnMut(&u32, &u32) -> Ordering {
        if range.len() <= 1 {
            return;
        }
        let limit = self.limit.limit_rows(self.rows);
        if limit <= range.start {
            return;
        }
        if limit < range.end {
            if asc {
                let permutations = &mut self.permutation[range.start..range.end];
                let (p, _, _) = permutations.select_nth_unstable_by(limit - range.start, &mut cmp);
                p.sort_unstable_by(&mut cmp);
            } else {
                self.do_inner_sort_dyn(&mut |a, b| cmp(b, a), range);
            }
        } else {
            let permutations = &mut self.permutation[range.start..range.end];
            permutations.sort_unstable_by(&mut cmp);
            if !asc {
                permutations.reverse();
            }
        }
    }

    fn sort_range_dyn(
        &mut self,
        asc: bool,
        cmp: &mut dyn FnMut(&u32, &u32) -> Ordering,
        range: Range<usize>,
    ) {
        if range.len() <= 1 {
            return;
        }
        let limit = self.limit.limit_rows(self.rows);
        if limit <= range.start {
            return;
        }
        if !asc && limit < range.end {
            self.do_inner_sort_dyn(&mut |a, b| cmp(b, a), range);
        } else {
            self.do_inner_sort_dyn(cmp, range.clone());
            if !asc {
                self.permutation[range].reverse();
            }
        }
    }

    fn update_equality_range(
        &mut self,
        validity: Option<&Bitmap>,
        mut cmp: impl FnMut(&u32, &u32) -> Ordering,
        start: usize,
        end: usize,
    ) {
        for i in start..end {
            let a = self.permutation[i];
            let b = self.permutation[i - 1];
            let is_equal = if let Some(v) = validity {
                let va = v.get_bit(a as _);
                let vb = v.get_bit(b as _);
                if va && vb {
                    cmp(&a, &b) == Ordering::Equal
                } else {
                    !va && !vb
                }
            } else {
                cmp(&a, &b) == Ordering::Equal
            };
            self.equality_index[i] &= u8::from(is_equal);
        }
    }

    fn next_equal_range(&self, current: usize) -> Option<(usize, usize)> {
        let len = self.rows;
        if current >= len {
            return None;
        }
        let pos = memchr(1, &self.equality_index[current..len])?;
        let start = current + pos;
        let end = if let Some(pos) = memchr(0, &self.equality_index[start..len]) {
            start + pos
        } else {
            len
        };
        Some((start, end))
    }

    /// Monomorphized fast path for primitive numeric/decimal/string columns.
    fn sort_by_asc<C>(&mut self, mut cmp: C)
    where C: FnMut(&u32, &u32) -> Ordering {
        let validity = self.validity.take();
        let ordering_desc = self.ordering_descs[self.current_column_index].clone();
        let need_update_equality_index = self.need_update_equality_index();

        if self.ordering_descs.len() == 1 && !need_update_equality_index {
            let range = if let Some(ref valids) = validity {
                self.partition_nulls(valids, ordering_desc.nulls_first, 0..self.rows)
            } else {
                0..self.rows
            };
            self.sort_range_asc(ordering_desc.asc, cmp, range);
            return;
        }

        let mut current = 1;
        while let Some((start, end)) = self.next_equal_range(current) {
            let range = if let Some(ref valids) = validity {
                self.partition_nulls(valids, ordering_desc.nulls_first, (start - 1)..end)
            } else {
                (start - 1)..end
            };
            self.sort_range_asc(ordering_desc.asc, &mut cmp, range);
            if need_update_equality_index {
                self.update_equality_range(validity.as_ref(), &mut cmp, start, end);
            }
            current = end;
        }
    }

    fn sort_slice_asc<T: Ord + Copy>(&mut self, values: &[T]) {
        assert!(values.len() == self.rows);
        self.sort_by_asc(|&a, &b| values[a as usize].cmp(&values[b as usize]));
    }

    /// Shared non-generic sort path for complex/low-frequency column types and custom comparators.
    fn sort_by_dyn(&mut self, cmp: &mut dyn FnMut(&u32, &u32) -> Ordering) {
        let validity = self.validity.take();
        let ordering_desc = self.ordering_descs[self.current_column_index].clone();
        let need_update_equality_index = self.need_update_equality_index();

        if self.ordering_descs.len() == 1 && !need_update_equality_index {
            let range = if let Some(ref valids) = validity {
                self.partition_nulls(valids, ordering_desc.nulls_first, 0..self.rows)
            } else {
                0..self.rows
            };
            self.sort_range_dyn(ordering_desc.asc, cmp, range);
            return;
        }

        let mut current = 1;
        while let Some((start, end)) = self.next_equal_range(current) {
            let range = if let Some(ref valids) = validity {
                self.partition_nulls(valids, ordering_desc.nulls_first, (start - 1)..end)
            } else {
                (start - 1)..end
            };
            self.sort_range_dyn(ordering_desc.asc, cmp, range);
            if need_update_equality_index {
                self.update_equality_range(validity.as_ref(), |a, b| cmp(a, b), start, end);
            }
            current = end;
        }
    }

    pub fn equality_index(&self) -> &[u8] {
        debug_assert!(self.force_equality);
        &self.equality_index
    }
}

impl ValueVisitor for SortCompare {
    fn visit_scalar(&mut self, _scalar: crate::Scalar) -> Result<()> {
        Ok(())
    }

    // faster path for numeric
    fn visit_number<T: Number>(&mut self, column: Buffer<T>) -> Result<()> {
        self.sort_slice_asc(column.as_slice());
        Ok(())
    }

    fn visit_decimal<T: Decimal>(&mut self, column: Buffer<T>, _: DecimalSize) -> Result<()> {
        self.sort_slice_asc(column.as_slice());
        Ok(())
    }

    fn visit_timestamp(&mut self, buffer: Buffer<i64>) -> Result<()> {
        self.visit_number(buffer)
    }

    fn visit_timestamp_ntz(&mut self, buffer: Buffer<i64>) -> Result<()> {
        self.visit_number(buffer)
    }

    fn visit_date(&mut self, buffer: Buffer<i32>) -> Result<()> {
        self.visit_number(buffer)
    }

    fn visit_string(&mut self, column: StringColumn) -> Result<()> {
        assert!(column.len() == self.rows);
        self.sort_by_asc(|&a, &b| StringColumn::compare(&column, a as usize, &column, b as usize));
        Ok(())
    }

    fn visit_typed_column<T: ValueType>(&mut self, col: T::Column, _: &DataType) -> Result<()> {
        assert!(T::column_len(&col) == self.rows);
        self.sort_by_dyn(&mut |&a, &b| {
            let left = unsafe { T::index_column_unchecked(&col, a as _) };
            let right = unsafe { T::index_column_unchecked(&col, b as _) };
            T::compare(left, right)
        });
        Ok(())
    }

    fn visit_nullable(&mut self, column: Box<NullableColumn<AnyType>>) -> Result<()> {
        if column.validity().null_count() > 0 {
            self.validity = Some(column.validity().clone());
        }
        self.visit_column(column.column().clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Column;
    use crate::DataBlock;
    use crate::types::ArgType;
    use crate::types::ArrayColumn;
    use crate::types::ArrayType;
    use crate::types::Int64Type;

    #[test]
    fn test_take_permutation() {
        let test_cases1 = vec![
            (12, LimitType::None, 0..12),
            (12, LimitType::LimitRows(5), 0..5),
        ];

        let test_cases2 = vec![
            (12, LimitType::LimitRank(5), 0..11),
            (12, LimitType::LimitRank(3), 0..6),
            (12, LimitType::LimitRank(4), 0..7),
            (12, LimitType::LimitRank(5), 0..11),
        ];

        for (c, limit, range) in test_cases1 {
            let sort_compare = SortCompare::new(vec![], c, limit);

            let permutation = sort_compare.take_permutation();
            let result: Vec<u32> = range.map(|c| c as u32).collect();
            assert_eq!(permutation, result);
        }

        for (c, limit, range) in test_cases2 {
            let mut sort_compare = SortCompare::new(vec![], c, limit);
            sort_compare.equality_index = vec![1, 0, 0, 1, 1, 1, 0, 0, 1, 1, 1, 0];
            let permutation = sort_compare.take_permutation();
            let result: Vec<u32> = range.map(|c| c as u32).collect();
            assert_eq!(permutation, result);
        }
    }

    fn build_i64_array_column(rows: Vec<Vec<i64>>) -> Column {
        let mut values = Vec::new();
        let mut offsets = Vec::with_capacity(rows.len() + 1);
        offsets.push(0_u64);
        for row in rows {
            values.extend(row);
            offsets.push(values.len() as u64);
        }
        let col = ArrayColumn::<Int64Type>::new(Buffer::from(values), Buffer::from(offsets));
        ArrayType::<Int64Type>::upcast_column(col)
    }

    #[test]
    fn test_sort_rank_limit_array_number() {
        let array_col =
            build_i64_array_column(vec![vec![2], vec![1], vec![1], vec![3], vec![2], vec![4]]);
        let block = DataBlock::new_from_columns(vec![array_col]);

        let sorted = DataBlock::sort_with_type(
            block,
            &[SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            }],
            LimitType::LimitRank(2),
        )
        .unwrap();

        let expected = build_i64_array_column(vec![vec![1], vec![1], vec![2], vec![2]]);
        assert_eq!(sorted.num_rows(), 4);
        assert_eq!(sorted.get_by_offset(0).to_column(), expected);
    }
}
