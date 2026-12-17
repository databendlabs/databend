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

use std::ops::Not;

use databend_common_column::binview::View;
use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::TrueIdxIter;
use databend_common_column::buffer::Buffer;

use crate::Column;
use crate::ColumnBuilder;
use crate::Scalar;
use crate::Value;
use crate::kernels::select_if_then_else;
use crate::types::NullableColumn;
use crate::types::StringColumn;
use crate::types::binary::BinaryColumn;
use crate::types::decimal::DecimalColumn;
use crate::types::geography::GeographyColumn;
use crate::types::number::NumberColumn;
use crate::types::variant::JSONB_NULL;
use crate::with_decimal_type;
use crate::with_number_type;

/// Sets the rows of `values` that are unset in `validity` to the default value of their type.
/// `values` is returned as it is when those rows already hold it.
pub fn reset_null_values(values: Column, validity: &Bitmap) -> Column {
    assert_eq!(values.len(), validity.len());
    if validity.null_count() == 0 {
        return values;
    }
    let nulls = validity.not();
    reset_values(values, validity, &nulls)
}

/// `nulls` is the negation of `validity`.
fn reset_values(values: Column, validity: &Bitmap, nulls: &Bitmap) -> Column {
    match values {
        Column::Null { .. } | Column::EmptyArray { .. } | Column::EmptyMap { .. } => values,
        Column::Number(col) => Column::Number(with_number_type!(|NUM_TYPE| match col {
            NumberColumn::NUM_TYPE(buffer) =>
                NumberColumn::NUM_TYPE(reset_fixed_values(buffer, nulls)),
        })),
        Column::Decimal(col) => Column::Decimal(with_decimal_type!(|DECIMAL| match col {
            DecimalColumn::DECIMAL(buffer, size) => {
                DecimalColumn::DECIMAL(reset_fixed_values(buffer, nulls), size)
            }
        })),
        Column::Timestamp(buffer) => Column::Timestamp(reset_fixed_values(buffer, nulls)),
        Column::TimestampTz(buffer) => Column::TimestampTz(reset_fixed_values(buffer, nulls)),
        Column::TimestampNtz(buffer) => Column::TimestampNtz(reset_fixed_values(buffer, nulls)),
        Column::Date(buffer) => Column::Date(reset_fixed_values(buffer, nulls)),
        Column::Interval(buffer) => Column::Interval(reset_fixed_values(buffer, nulls)),
        Column::Boolean(bits) => Column::Boolean(&bits & validity),
        Column::String(col) => Column::String(reset_string_values(col, nulls)),
        Column::Binary(col) => Column::Binary(reset_binary_values(col, nulls, None)),
        Column::Bitmap(col) => Column::Bitmap(reset_binary_values(col, nulls, None)),
        // The dynamically typed builder writes a JSON null under a NULL row.
        Column::Variant(col) => Column::Variant(reset_binary_values(col, nulls, Some(JSONB_NULL))),
        Column::Geometry(col) => Column::Geometry(reset_binary_values(col, nulls, None)),
        Column::Geography(col) => {
            Column::Geography(GeographyColumn(reset_binary_values(col.0, nulls, None)))
        }
        Column::Array(col) if all_empty_at(col.offsets(), nulls) => Column::Array(col),
        Column::Map(col) if all_empty_at(col.offsets(), nulls) => Column::Map(col),
        Column::Tuple(fields) => Column::Tuple(
            fields
                .into_iter()
                .map(|field| reset_values(field, validity, nulls))
                .collect(),
        ),
        // The default value of a nullable value is NULL.
        Column::Nullable(col) => {
            let (inner, inner_validity) = col.destructure();
            let inner_validity = if null_indices(nulls).any(|row| inner_validity.get_bit(row)) {
                &inner_validity & validity
            } else {
                inner_validity
            };
            Column::Nullable(Box::new(NullableColumn::new(inner, inner_validity)))
        }
        // Decoded only when a NULL row is not the default value.
        Column::Encoded(col) => {
            let default = Scalar::default_value(&col.data_type());
            let default = default.as_ref();
            if null_indices(nulls).all(|row| col.index(row).is_some_and(|value| value == default)) {
                Column::Encoded(col)
            } else {
                reset_values(col.decode(), validity, nulls)
            }
        }
        values => {
            let data_type = values.data_type();
            let defaults = ColumnBuilder::repeat_default(&data_type, values.len()).build();
            select_if_then_else(
                validity,
                &Value::Column(values),
                &Value::Column(defaults),
                &data_type,
            )
        }
    }
}

fn null_indices(nulls: &Bitmap) -> TrueIdxIter<'_> {
    TrueIdxIter::new(nulls.len(), Some(nulls))
}

fn reset_fixed_values<T: Copy + Default + PartialEq>(
    buffer: Buffer<T>,
    nulls: &Bitmap,
) -> Buffer<T> {
    let default = T::default();
    if null_indices(nulls).all(|row| buffer[row] == default) {
        return buffer;
    }
    let mut values = buffer.to_vec();
    for row in null_indices(nulls) {
        values[row] = default;
    }
    values.into()
}

/// Copies the views only; the data buffers stay shared.
fn reset_string_values(col: StringColumn, nulls: &Bitmap) -> StringColumn {
    if null_indices(nulls).all(|row| col.views()[row].length == 0) {
        return col;
    }
    let mut views = col.views().to_vec();
    for row in null_indices(nulls) {
        views[row] = View::default();
    }
    StringColumn::new_unchecked(
        views.into(),
        col.data_buffers().clone(),
        None,
        Some(col.total_buffer_len()),
    )
}

/// Rebuilds the column with empty NULL rows, unless they are all empty or `placeholder`.
fn reset_binary_values(
    col: BinaryColumn,
    nulls: &Bitmap,
    placeholder: Option<&[u8]>,
) -> BinaryColumn {
    let (data, offsets) = (col.data(), col.offsets());
    let value = |row: usize| &data[offsets[row] as usize..offsets[row + 1] as usize];
    // One pass over the NULL rows: whether any holds a value, and the bytes they all hold.
    let mut holds_value = false;
    let mut null_bytes = 0;
    for row in null_indices(nulls) {
        let value = value(row);
        holds_value |= !value.is_empty() && Some(value) != placeholder;
        null_bytes += value.len();
    }
    if !holds_value {
        return col;
    }
    // A sliced column keeps the whole data buffer: reserve only the bytes of its valid rows.
    let len = offsets.len() - 1;
    let total = (offsets[len] - offsets[0]) as usize;
    let mut new_data = Vec::with_capacity(total - null_bytes);
    let mut new_offsets = Vec::with_capacity(offsets.len());
    new_offsets.push(0);
    for (row, is_null) in nulls.iter().enumerate() {
        if !is_null {
            new_data.extend_from_slice(value(row));
        }
        new_offsets.push(new_data.len() as u64);
    }
    BinaryColumn::new(new_data.into(), new_offsets.into())
}

/// Whether the rows of `nulls` are empty arrays.
fn all_empty_at(offsets: &Buffer<u64>, nulls: &Bitmap) -> bool {
    null_indices(nulls).all(|row| offsets[row] == offsets[row + 1])
}
