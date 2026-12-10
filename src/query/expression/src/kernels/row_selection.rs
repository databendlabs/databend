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

use databend_common_column::bitmap::Bitmap;
use databend_common_column::buffer::Buffer;
use databend_common_exception::Result;

use crate::BlockEntry;
use crate::Column;
use crate::ColumnBuilder;
use crate::DataBlock;
use crate::Value;
use crate::kernels::has_nested_decimal;
use crate::types::binary::BinaryColumn;
use crate::types::binary::BinaryColumnBuilder;
use crate::types::nullable::NullableColumn;
use crate::types::simple_type::SimpleType;
use crate::types::string::StringColumn;
use crate::types::string::StringColumnBuilder;
use crate::types::*;
use crate::visitor::ValueVisitor;
use crate::with_opaque_mapped_type;

/// The rows that a take or filter kernel selects from a column, in the order
/// of the result: indices, repeated indices, ranges or a filter bitmap.
///
/// [`SelectionVisitor`] visits the column and calls these methods for its
/// values. The provided methods copy the values one selected row at a time;
/// a selection overrides them when it can copy values in bulk.
// The provided methods loop over `rows()` themselves: a closure called once
// per row is not inlined under the release `opt-level`.
pub trait RowSelection {
    fn num_rows(&self) -> usize;

    fn rows(&self) -> impl Iterator<Item = usize> + '_;

    fn keeps_all(&self, _column: &Column) -> Option<bool> {
        None
    }

    fn copies_strings(&self, column: &StringColumn) -> bool;

    fn select_values<T: Copy>(&self, values: &[T]) -> Vec<T>;

    fn select_bits(&self, bitmap: &Bitmap) -> Bitmap;

    fn select_binary(&self, column: &BinaryColumn) -> BinaryColumn {
        let offsets = column.offsets().as_slice();
        let mut total_bytes = 0usize;
        for row in self.rows() {
            total_bytes += (offsets[row + 1] - offsets[row]) as usize;
        }
        let mut builder = BinaryColumnBuilder::with_capacity(self.num_rows(), total_bytes);
        for row in self.rows() {
            builder.put_slice(unsafe { column.index_unchecked(row) });
            builder.commit_row();
        }
        builder.build()
    }

    fn copy_strings(&self, column: &StringColumn) -> StringColumn {
        let mut builder = StringColumnBuilder::with_capacity(self.num_rows());
        for row in self.rows() {
            unsafe { builder.put_and_commit(column.index_unchecked(row)) };
        }
        builder.build()
    }

    fn select_typed<T: ValueType>(&self, column: &T::Column, data_type: &DataType) -> Column {
        push_rows::<T>(self.rows(), column, data_type, self.num_rows())
    }
}

fn push_rows<T: ValueType>(
    rows: impl Iterator<Item = usize>,
    column: &T::Column,
    data_type: &DataType,
    num_rows: usize,
) -> Column {
    let mut builder = ColumnBuilder::with_capacity(data_type, num_rows);
    let mut inner_builder = T::downcast_builder(&mut builder);
    for row in rows {
        inner_builder.push_item(unsafe { T::index_column_unchecked(column, row) });
    }
    drop(inner_builder);
    builder.build()
}

/// Selects the rows of a [`RowSelection`] from the columns it visits.
pub struct SelectionVisitor<S> {
    pub(super) selection: S,
    result: Option<Value<AnyType>>,
}

impl<S: RowSelection> SelectionVisitor<S> {
    pub(super) fn from_selection(selection: S) -> Self {
        Self {
            selection,
            result: None,
        }
    }

    pub fn take_result(&mut self) -> Option<Value<AnyType>> {
        self.result.take()
    }

    pub(super) fn select_entry(&mut self, entry: &BlockEntry) -> Result<BlockEntry> {
        self.visit_value(entry.value())?;
        let value = self.result.take().unwrap();
        Ok(BlockEntry::new(value, || {
            (entry.data_type(), self.selection.num_rows())
        }))
    }

    pub(super) fn select_block(&mut self, block: &DataBlock) -> Result<DataBlock> {
        let entries = block
            .columns()
            .iter()
            .map(|entry| self.select_entry(entry))
            .collect::<Result<Vec<_>>>()?;
        Ok(DataBlock::new_with_meta(
            entries,
            self.selection.num_rows(),
            block.get_meta().cloned(),
        ))
    }

    fn set_column(&mut self, column: Column) {
        self.result = Some(Value::Column(column));
    }

    fn select_buffer<T: Copy>(&self, buffer: &Buffer<T>) -> Buffer<T> {
        self.selection.select_values(buffer.as_slice()).into()
    }
}

impl<S: RowSelection> ValueVisitor for SelectionVisitor<S> {
    fn visit_value(&mut self, value: Value<AnyType>) -> Result<()> {
        match value {
            Value::Scalar(scalar) => self.visit_scalar(scalar),
            Value::Column(column) => match self.selection.keeps_all(&column) {
                Some(true) => {
                    self.set_column(column);
                    Ok(())
                }
                Some(false) => {
                    self.set_column(column.slice(0..0));
                    Ok(())
                }
                None => self.visit_column(column),
            },
        }
    }

    fn visit_scalar(&mut self, scalar: crate::Scalar) -> Result<()> {
        self.result = Some(Value::Scalar(scalar));
        Ok(())
    }

    fn visit_column(&mut self, column: Column) -> Result<()> {
        Self::visit_column_use_simple_type(column, self)
    }

    fn visit_nullable(&mut self, column: Box<NullableColumn<AnyType>>) -> Result<()> {
        let (column, validity) = column.destructure();
        self.visit_boolean(validity)?;
        let validity =
            BooleanType::try_downcast_column(self.result.take().unwrap().as_column().unwrap())
                .unwrap();

        self.visit_column(column)?;
        let result = self.result.take().unwrap();
        let result = result.as_column().unwrap();
        self.set_column(result.clone().wrap_nullable(Some(validity)));
        Ok(())
    }

    /// Selects the encoded values (keys / deltas) and keeps the encoding.
    fn visit_encoded(&mut self, mut column: Box<EncodedColumn>) -> Result<()> {
        // Reuses the box of the input column.
        *column =
            column.map_codes(|codes| crate::map_narrow_buffer!(codes, |b| self.select_buffer(&b)));
        self.set_column(Column::Encoded(column));
        Ok(())
    }

    fn visit_typed_column<T: ValueType>(
        &mut self,
        column: T::Column,
        data_type: &DataType,
    ) -> Result<()> {
        let num_rows = self.selection.num_rows();
        // Only a nested type can hold a non-strict decimal child: a top-level
        // decimal is selected by `visit_simple_type`.
        let column = if has_nested_decimal(data_type)
            && has_non_strict_child(&T::upcast_column_with_type(column.clone(), data_type))
        {
            push_rows::<T>(self.selection.rows(), &column, data_type, num_rows)
        } else {
            self.selection.select_typed::<T>(&column, data_type)
        };
        self.set_column(column);
        Ok(())
    }

    fn visit_simple_type<T: SimpleType>(
        &mut self,
        buffer: Buffer<T::Scalar>,
        data_type: &DataType,
    ) -> Result<()> {
        self.set_column(T::upcast_column(self.select_buffer(&buffer), data_type));
        Ok(())
    }

    fn visit_boolean(&mut self, bitmap: Bitmap) -> Result<()> {
        // Fast path: a bitmap of one value selects that value.
        let unset_bits = bitmap.null_count();
        let bitmap = if unset_bits == 0 || unset_bits == bitmap.len() {
            let num_rows = self.selection.num_rows();
            match num_rows <= bitmap.len() {
                true => bitmap.sliced(0, num_rows),
                false => Bitmap::new_constant(unset_bits == 0, num_rows),
            }
        } else {
            self.selection.select_bits(&bitmap)
        };
        self.set_column(BooleanType::upcast_column(bitmap));
        Ok(())
    }

    fn visit_binary(&mut self, column: BinaryColumn) -> Result<()> {
        self.set_column(BinaryType::upcast_column(
            self.selection.select_binary(&column),
        ));
        Ok(())
    }

    fn visit_variant(&mut self, column: BinaryColumn) -> Result<()> {
        self.set_column(VariantType::upcast_column(
            self.selection.select_binary(&column),
        ));
        Ok(())
    }

    fn visit_bitmap(&mut self, column: BinaryColumn) -> Result<()> {
        self.set_column(BitmapType::upcast_column(
            self.selection.select_binary(&column),
        ));
        Ok(())
    }

    fn visit_string(&mut self, column: StringColumn) -> Result<()> {
        let column = if self.selection.copies_strings(&column) {
            self.selection.copy_strings(&column)
        } else {
            let views = self.select_buffer(column.views());
            unsafe {
                StringColumn::new_unchecked_unknown_md(views, column.data_buffers().clone(), None)
            }
        };
        self.set_column(StringType::upcast_column(column));
        Ok(())
    }

    fn visit_opaque(&mut self, column: OpaqueColumn) -> Result<()> {
        self.set_column(with_opaque_mapped_type!(|T| match column {
            OpaqueColumn::T(buffer) => OpaqueType::<T>::upcast_column(self.select_buffer(&buffer)),
        }));
        Ok(())
    }
}

/// Whether `column` has a decimal child whose width is not the strict width
/// of its precision. Such a child cannot be appended in bulk to a builder,
/// which has the strict width; pushing row by row converts it. An encoded
/// child is reported too, since the width of its decoded values is not known
/// here.
fn has_non_strict_child(column: &Column) -> bool {
    match column {
        Column::Decimal(decimal) => !decimal.is_strict_decimal(),
        Column::Nullable(nullable) => has_non_strict_child(nullable.column()),
        Column::Array(array) | Column::Map(array) => has_non_strict_child(array.values()),
        Column::Tuple(fields) => fields.iter().any(has_non_strict_child),
        Column::Encoded(_) => true,
        _ => false,
    }
}
