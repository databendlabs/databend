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

use std::mem::MaybeUninit;
use std::ops::Range;

use binary::BinaryColumnBuilder;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::TrueIdxIter;
use databend_common_column::bitmap::compress;
use databend_common_exception::Result;
use string::StringColumnBuilder;

use super::row_selection::RowSelection;
use super::row_selection::SelectionVisitor;
use crate::Column;
use crate::ColumnBuilder;
use crate::DataBlock;
use crate::Value;
use crate::kernels::mask_segments::Segment;
use crate::kernels::mask_segments::for_each_segment;
use crate::types::binary::BinaryColumn;
use crate::types::string::StringColumn;
use crate::types::*;
use crate::visitor::ValueVisitor;

impl DataBlock {
    pub fn filter_with_bitmap(self, bitmap: &Bitmap) -> Result<DataBlock> {
        if self.num_rows() == 0 {
            return Ok(self);
        }

        let count_zeros = bitmap.null_count();
        match count_zeros {
            0 => Ok(self),
            _ => {
                if count_zeros == self.num_rows() {
                    return Ok(self.slice(0..0));
                }

                FilterVisitor::new(bitmap).select_block(&self)
            }
        }
    }

    pub fn filter_boolean_value(self, filter: &Value<BooleanType>) -> Result<DataBlock> {
        if self.num_rows() == 0 {
            return Ok(self);
        }

        match filter {
            Value::Scalar(s) => {
                if *s {
                    Ok(self)
                } else {
                    Ok(self.slice(0..0))
                }
            }
            Value::Column(bitmap) => Self::filter_with_bitmap(self, bitmap),
        }
    }
}

impl Column {
    pub fn filter(&self, bitmap: &Bitmap) -> Column {
        let mut filter_visitor = FilterVisitor::new(bitmap);
        filter_visitor
            .visit_value(Value::Column(self.clone()))
            .unwrap();
        filter_visitor.take_result().unwrap().into_column().unwrap()
    }
}

/// The iteration strategy used to evaluate [`FilterVisitor`]
///
/// Under both `SlicesIterator` and `IndexIterator`, a column is filtered one
/// 64-row word of the filter at a time (see `filter_rows`), which adapts to
/// the density of each word. The two strategies differ only for string
/// columns.
#[derive(Debug)]
pub enum IterationStrategy {
    None,
    All,
    /// String columns keep their data buffers and filter the views.
    SlicesIterator,
    /// String columns copy the selected strings into new buffers.
    IndexIterator,
}

/// based on <https://dl.acm.org/doi/abs/10.1145/3465998.3466009>
pub const SELECTIVITY_THRESHOLD: f64 = 0.8;

impl IterationStrategy {
    fn default_strategy(length: usize, true_count: usize) -> Self {
        if length == 0 || true_count == 0 {
            return IterationStrategy::None;
        }
        if length == true_count {
            return IterationStrategy::All;
        }
        let selectivity_frac = true_count as f64 / length as f64;
        if selectivity_frac > SELECTIVITY_THRESHOLD {
            return IterationStrategy::SlicesIterator;
        }
        IterationStrategy::IndexIterator
    }
}

pub struct FilterSelection<'a> {
    filter: &'a Bitmap,
    num_rows: usize,
    strategy: IterationStrategy,
}

pub type FilterVisitor<'a> = SelectionVisitor<FilterSelection<'a>>;

impl<'a> FilterVisitor<'a> {
    pub fn new(filter: &'a Bitmap) -> Self {
        let num_rows = filter.len() - filter.null_count();
        let strategy = IterationStrategy::default_strategy(filter.len(), num_rows);
        SelectionVisitor::from_selection(FilterSelection {
            filter,
            num_rows,
            strategy,
        })
    }

    pub fn with_strategy(mut self, strategy: IterationStrategy) -> Self {
        self.selection.strategy = strategy;
        self
    }
}

impl RowSelection for FilterSelection<'_> {
    fn num_rows(&self) -> usize {
        self.num_rows
    }

    fn rows(&self) -> impl Iterator<Item = usize> + '_ {
        TrueIdxIter::new(self.filter.len(), Some(self.filter))
    }

    fn keeps_all(&self, column: &Column) -> Option<bool> {
        assert_eq!(column.len(), self.filter.len());
        match self.strategy {
            IterationStrategy::None => Some(false),
            IterationStrategy::All => Some(true),
            IterationStrategy::SlicesIterator | IterationStrategy::IndexIterator => None,
        }
    }

    fn copies_strings(&self, _column: &StringColumn) -> bool {
        matches!(self.strategy, IterationStrategy::IndexIterator)
    }

    fn select_values<T: Copy>(&self, values: &[T]) -> Vec<T> {
        let mut sink = FixedSink {
            values,
            out: Vec::with_capacity(self.num_rows),
        };
        filter_rows(self.filter, &mut sink);
        sink.out
    }

    fn select_bits(&self, bitmap: &Bitmap) -> Bitmap {
        compress(self.filter, bitmap)
    }

    fn select_binary(&self, column: &BinaryColumn) -> BinaryColumn {
        let mut sink = BinarySink {
            values: column,
            builder: BinaryColumnBuilder::with_capacity(self.num_rows, 0),
        };
        filter_rows(self.filter, &mut sink);
        sink.builder.build()
    }

    fn copy_strings(&self, column: &StringColumn) -> StringColumn {
        let mut sink = StringSink {
            values: column,
            builder: StringColumnBuilder::with_capacity(self.num_rows),
        };
        filter_rows(self.filter, &mut sink);
        sink.builder.build()
    }

    fn select_typed<T: ValueType>(&self, column: &T::Column, data_type: &DataType) -> Column {
        let mut builder = ColumnBuilder::with_capacity(data_type, self.num_rows);
        filter_rows(self.filter, &mut TypedSink::<T> {
            column,
            builder: T::downcast_builder(&mut builder),
        });
        builder.build()
    }
}

/// A mixed word with at most this many set bits copies its selected values
/// one set bit at a time; a denser word uses a branch-free loop over all of
/// its rows.
const SPARSE_WORD_BITS: u32 = 16;

/// A mixed word with at least this many set bits is copied as the runs
/// between its unset bits, merged with the runs of the neighboring words.
const DENSE_WORD_BITS: u32 = 60;

/// Receives the selected rows of a filter from [`filter_rows`], in row order.
trait RowSink {
    /// Copies the rows of `rows`, which are all selected.
    fn copy_run(&mut self, rows: Range<usize>);

    /// Copies the rows `start + i` for the set bits `i` of `word`, a word with
    /// both set and unset bits; `ones` is its number of set bits, and `len` its
    /// number of rows.
    fn copy_word(&mut self, word: u64, ones: u32, start: usize, len: usize);
}

/// Passes the selected rows of `mask` to `sink`. Runs of selected rows (whole
/// set words, and the parts of dense words between their unset bits, merged
/// across words) are copied in bulk; words with no set bit are skipped.
fn filter_rows(mask: &Bitmap, sink: &mut impl RowSink) {
    let mut runs = RunMerger { sink, run: 0..0 };
    for_each_segment(mask, |segment| match segment {
        Segment::Run {
            set: true,
            start,
            len,
        } => runs.push(start, start + len),
        Segment::Run { set: false, .. } => {}
        Segment::Mixed { word, start, len } => {
            let ones = word.count_ones();
            if ones >= DENSE_WORD_BITS {
                let mut row = 0;
                for_each_set_bit(!word & low_bits(len), |unset| {
                    if unset > row {
                        runs.push(start + row, start + unset);
                    }
                    row = unset + 1;
                });
                if row < len {
                    runs.push(start + row, start + len);
                }
            } else {
                runs.flush();
                runs.sink.copy_word(word, ones, start, len);
            }
        }
    });
    runs.flush();
}

/// Merges consecutive runs of rows before passing them to the sink.
struct RunMerger<'a, S> {
    sink: &'a mut S,
    /// The pending run.
    run: Range<usize>,
}

impl<S: RowSink> RunMerger<'_, S> {
    #[inline]
    fn push(&mut self, start: usize, end: usize) {
        if start != self.run.end {
            self.flush();
            self.run.start = start;
        }
        self.run.end = end;
    }

    #[inline]
    fn flush(&mut self) {
        if !self.run.is_empty() {
            self.sink.copy_run(self.run.clone());
            self.run.start = self.run.end;
        }
    }
}

/// Calls `f` with the position of each set bit of `word`, lowest first.
#[inline(always)]
fn for_each_set_bit(mut word: u64, mut f: impl FnMut(usize)) {
    while word != 0 {
        f(word.trailing_zeros() as usize);
        word &= word - 1;
    }
}

/// The bits below `len`, for `len <= 64`.
#[inline]
fn low_bits(len: usize) -> u64 {
    if len == 64 { u64::MAX } else { (1 << len) - 1 }
}

/// Fixed-width values.
struct FixedSink<'a, T> {
    values: &'a [T],
    out: Vec<T>,
}

impl<T: Copy> RowSink for FixedSink<'_, T> {
    #[inline]
    fn copy_run(&mut self, rows: Range<usize>) {
        self.out.extend_from_slice(&self.values[rows]);
    }

    #[inline]
    fn copy_word(&mut self, word: u64, ones: u32, start: usize, len: usize) {
        let src = &self.values[start..start + len];
        let out = &mut self.out;
        // The selected values of a word are written to the next 64 free slots
        // of `out`; near the end of `out` they are pushed one by one.
        let Some(window) = out.spare_capacity_mut().first_chunk_mut::<64>() else {
            for_each_set_bit(word, |i| out.push(src[i]));
            return;
        };
        // A mixed word has fewer than 64 set bits, so `selected & 63` is
        // `selected`; the mask lets the compiler drop the bounds check.
        let mut selected = 0;
        if ones <= SPARSE_WORD_BITS {
            for_each_set_bit(word, |i| {
                window[selected & 63] = MaybeUninit::new(src[i]);
                selected += 1;
            });
        } else {
            // Writes every value to the next slot, and moves to the next slot
            // only when the value is selected.
            for (i, value) in src.iter().enumerate() {
                window[selected & 63] = MaybeUninit::new(*value);
                selected += ((word >> i) & 1) as usize;
            }
        }
        let len = out.len() + selected;
        // SAFETY: the first `selected` slots after the end of `out` are
        // initialized, and they are within its capacity.
        unsafe { out.set_len(len) };
    }
}

/// Copies the selected strings into new buffers.
struct StringSink<'a> {
    values: &'a StringColumn,
    builder: StringColumnBuilder,
}

impl StringSink<'_> {
    #[inline]
    fn copy_row(&mut self, row: usize) {
        // SAFETY: `row` is a row of the filter, which has the length of the
        // column.
        unsafe {
            self.builder
                .put_and_commit(self.values.value_unchecked(row))
        };
    }
}

impl RowSink for StringSink<'_> {
    fn copy_run(&mut self, rows: Range<usize>) {
        rows.for_each(|row| self.copy_row(row));
    }

    fn copy_word(&mut self, word: u64, _ones: u32, start: usize, _len: usize) {
        for_each_set_bit(word, |i| self.copy_row(start + i));
    }
}

/// `Binary` and `Variant` values.
struct BinarySink<'a> {
    values: &'a BinaryColumn,
    builder: BinaryColumnBuilder,
}

impl RowSink for BinarySink<'_> {
    fn copy_run(&mut self, rows: Range<usize>) {
        self.builder.append_column(&self.values.slice(rows));
    }

    fn copy_word(&mut self, word: u64, _ones: u32, start: usize, _len: usize) {
        for_each_set_bit(word, |i| {
            // SAFETY: `start + i` is a row of the filter, which has the length
            // of the column.
            self.builder
                .put_slice(unsafe { self.values.index_unchecked(start + i) });
            self.builder.commit_row();
        });
    }
}

/// Any other type, through its `ValueType`.
struct TypedSink<'a, 'b, T: ValueType> {
    column: &'a T::Column,
    builder: T::ColumnBuilderMut<'b>,
}

impl<T: ValueType> RowSink for TypedSink<'_, '_, T> {
    fn copy_run(&mut self, rows: Range<usize>) {
        T::append_column_mut(&mut self.builder, &T::slice_column(self.column, rows));
    }

    fn copy_word(&mut self, word: u64, _ones: u32, start: usize, _len: usize) {
        for_each_set_bit(word, |i| {
            // SAFETY: `start + i` is a row of the filter, which has the length
            // of the column.
            let item = unsafe { T::index_column_unchecked(self.column, start + i) };
            T::push_item_mut(&mut self.builder, item);
        });
    }
}
