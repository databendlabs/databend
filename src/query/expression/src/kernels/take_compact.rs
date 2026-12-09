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

use binary::BinaryColumnBuilder;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::Result;

use super::RepeatIndex;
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
    pub fn take_compacted_indices(&self, indices: &[RepeatIndex], num_rows: usize) -> Result<Self> {
        if indices.is_empty() {
            return Ok(self.slice(0..0));
        }

        // Each [`RepeatIndex`] holds an `index` and a repeat `count`, whose sum must equal `num_rows`.
        debug_assert_eq!(
            indices.iter().fold(0, |acc, idx| acc + idx.count as usize),
            num_rows
        );

        SelectionVisitor::from_selection(RepeatSelection { indices, num_rows }).select_block(self)
    }
}

struct RepeatSelection<'a> {
    indices: &'a [RepeatIndex],
    num_rows: usize,
}

impl RowSelection for RepeatSelection<'_> {
    fn num_rows(&self) -> usize {
        self.num_rows
    }

    fn rows(&self) -> impl Iterator<Item = usize> + '_ {
        self.indices.iter().flat_map(TakeIndex::iter)
    }

    fn copies_strings(&self, _column: &StringColumn) -> bool {
        false
    }

    fn select_values<T: Copy>(&self, values: &[T]) -> Vec<T> {
        let mut out = Vec::with_capacity(self.num_rows);
        for repeat in self.indices {
            repeat.take_primitive_types(values, &mut out);
        }
        out
    }

    fn select_bits(&self, bitmap: &Bitmap) -> Bitmap {
        let mut builder = MutableBitmap::with_capacity(self.num_rows);
        for repeat in self.indices {
            let value = bitmap.get_bit(repeat.row as usize);
            match repeat.count {
                1 => builder.push(value),
                count => builder.extend_constant(count as usize, value),
            }
        }
        builder.into()
    }

    fn select_binary(&self, column: &BinaryColumn) -> BinaryColumn {
        let mut builder = BinaryColumnBuilder::with_capacity(self.num_rows, 0);
        for repeat in self.indices {
            let value = unsafe { column.index_unchecked(repeat.row as usize) };
            match repeat.count {
                1 => {
                    builder.put_slice(value);
                    builder.commit_row();
                }
                count => builder.push_repeat(value, count as usize),
            }
        }
        builder.build()
    }

    fn select_typed<T: ValueType>(&self, column: &T::Column, data_type: &DataType) -> Column {
        let mut builder = ColumnBuilder::with_capacity(data_type, self.num_rows);
        let mut inner_builder = T::downcast_builder(&mut builder);
        for repeat in self.indices {
            let item = unsafe { T::index_column_unchecked(column, repeat.row as usize) };
            match repeat.count {
                1 => inner_builder.push_item(item),
                count => inner_builder.push_repeat(item, count as usize),
            }
        }
        drop(inner_builder);
        builder.build()
    }
}
