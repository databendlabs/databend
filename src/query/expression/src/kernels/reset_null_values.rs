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
use crate::types::AnyType;
use crate::types::ArrayColumn;
use crate::types::DataType;
use crate::types::NullableColumn;
use crate::types::NumberDataType;
use crate::types::StringColumn;
use crate::types::binary::BinaryColumn;
use crate::types::decimal::DecimalColumn;
use crate::types::geography::GeographyColumn;
use crate::types::number::NumberColumn;
use crate::types::variant::JSONB_NULL;
use crate::with_decimal_type;
use crate::with_number_type;

/// Resets the values under the NULL rows of every nullable column in `col`, `col` itself and
/// the nullable values of its arrays, maps and tuples, to the default value of their type. A
/// column whose NULL rows already hold it is returned as it is.
pub fn reset_null_values(col: Column) -> Column {
    match col {
        Column::Nullable(col) => {
            let (values, validity) = col.destructure();
            let values = if validity.null_count() == 0 {
                values
            } else {
                reset_values(values, &validity, &validity.not())
            };
            Column::Nullable(Box::new(NullableColumn::new(
                reset_null_values(values),
                validity,
            )))
        }
        Column::Array(col) => Column::Array(Box::new(reset_array(*col))),
        Column::Map(col) => Column::Map(Box::new(reset_array(*col))),
        Column::Tuple(fields) => Column::Tuple(fields.into_iter().map(reset_null_values).collect()),
        col => col,
    }
}

fn reset_array(col: ArrayColumn<AnyType>) -> ArrayColumn<AnyType> {
    ArrayColumn::new(
        reset_null_values(col.underlying_column()),
        col.underlying_offsets(),
    )
}

/// Sets the rows of `values` that are set in `nulls` to the default value of their type.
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
        // A NULL row holds a JSON null, as the dynamically typed builder writes, so that the
        // values stay valid JSONB.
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
        // Decoded only when a NULL row is not the default value. Floats are always decoded:
        // -0.0 equals the default 0.0, and `reset_fixed_values` compares the stored bits.
        Column::Encoded(col) => {
            let data_type = col.data_type();
            let is_float = matches!(
                data_type,
                DataType::Number(NumberDataType::Float32 | NumberDataType::Float64)
            );
            let default = Scalar::default_value(&data_type);
            let default = default.as_ref();
            if !is_float
                && null_indices(nulls).all(|row| col.index(row).is_some_and(|v| v == default))
            {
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

/// `T` is a number type without padding bytes.
fn reset_fixed_values<T: Copy + Default>(buffer: Buffer<T>, nulls: &Bitmap) -> Buffer<T> {
    let default = T::default();
    // Compared by stored bytes: `==` ignores the sign of a zero float, the offset of a
    // timestamp with time zone and the components of an interval that sum up to zero.
    fn bytes<T>(value: &T) -> &[u8] {
        // SAFETY: `value` is a valid `T`, and `T` has no padding bytes to read.
        unsafe { std::slice::from_raw_parts((value as *const T).cast::<u8>(), size_of::<T>()) }
    }
    if null_indices(nulls).all(|row| bytes(&buffer[row]) == bytes(&default)) {
        return buffer;
    }
    let mut values = buffer.to_vec();
    for row in null_indices(nulls) {
        values[row] = default;
    }
    values.into()
}

/// Copies the views. The data buffers stay shared, unless a NULL row referenced them: they
/// are then compacted, so that they no longer hold its string.
fn reset_string_values(col: StringColumn, nulls: &Bitmap) -> StringColumn {
    if null_indices(nulls).all(|row| col.views()[row].length == 0) {
        return col;
    }
    let mut views = col.views().to_vec();
    let mut in_buffers = false;
    for row in null_indices(nulls) {
        in_buffers |= views[row].length > View::MAX_INLINE_SIZE;
        views[row] = View::default();
    }
    let col = StringColumn::new_unchecked(
        views.into(),
        col.data_buffers().clone(),
        None,
        Some(col.total_buffer_len()),
    );
    if in_buffers { gc_string(col) } else { col }
}

/// Compacts the data buffers when they hold bytes that no row references.
fn gc_string(col: StringColumn) -> StringColumn {
    // Inlined strings reference no buffer.
    let ranges = || {
        col.views()
            .iter()
            .filter(|view| view.length > View::MAX_INLINE_SIZE)
            .map(|view| {
                let start = view.offset as u64;
                (view.buffer_idx, start, start + view.length as u64)
            })
    };

    // Views in buffer order that do not overlap, as a builder or a filter leaves them, each
    // reference their own bytes.
    let mut ordered = true;
    let mut referenced = 0;
    let mut end = (0, 0);
    for (buffer, start, stop) in ranges() {
        ordered &= (buffer, start) >= end;
        end = (buffer, stop);
        referenced += stop - start;
    }
    let total = col.total_buffer_len() as u64;
    if ordered {
        return if total > referenced { col.gc() } else { col };
    }

    // Views out of order, as a take or a dictionary leaves them, may repeat or overlap:
    // count the bytes they cover once.
    let mut ranges = ranges().collect::<Vec<_>>();
    ranges.sort_unstable();
    let mut covered = 0;
    let mut end = (0, 0);
    for (buffer, start, stop) in ranges {
        let start = if buffer == end.0 {
            start.max(end.1)
        } else {
            start
        };
        if stop > start {
            covered += stop - start;
            end = (buffer, stop);
        }
    }
    if total <= covered {
        col
    } else if referenced > covered {
        // Keeps one copy of a string that several rows reference.
        col.gc_with_dict(None)
    } else {
        col.gc()
    }
}

/// Rebuilds the column with `placeholder` (or nothing) on the NULL rows that hold a value. A
/// NULL row that is empty or holds `placeholder` is kept as it is.
fn reset_binary_values(
    col: BinaryColumn,
    nulls: &Bitmap,
    placeholder: Option<&[u8]>,
) -> BinaryColumn {
    let (data, offsets) = (col.data(), col.offsets());
    let value = |row: usize| &data[offsets[row] as usize..offsets[row + 1] as usize];
    let holds_value = |value: &[u8]| !value.is_empty() && Some(value) != placeholder;
    let placeholder = placeholder.unwrap_or_default();

    // One pass over the NULL rows: how many hold a value, and how many bytes these hold.
    let mut reset_rows = 0;
    let mut reset_bytes = 0;
    for row in null_indices(nulls) {
        let value = value(row);
        if holds_value(value) {
            reset_rows += 1;
            reset_bytes += value.len();
        }
    }
    if reset_rows == 0 {
        return col;
    }
    // A sliced column keeps the whole data buffer: reserve only the bytes that are written.
    let len = offsets.len() - 1;
    let total = (offsets[len] - offsets[0]) as usize;
    let mut new_data = Vec::with_capacity(total - reset_bytes + reset_rows * placeholder.len());
    let mut new_offsets = Vec::with_capacity(offsets.len());
    new_offsets.push(0);
    for (row, is_null) in nulls.iter().enumerate() {
        let value = value(row);
        new_data.extend_from_slice(if is_null && holds_value(value) {
            placeholder
        } else {
            value
        });
        new_offsets.push(new_data.len() as u64);
    }
    BinaryColumn::new(new_data.into(), new_offsets.into())
}

/// Whether the rows of `nulls` are empty arrays.
fn all_empty_at(offsets: &Buffer<u64>, nulls: &Bitmap) -> bool {
    null_indices(nulls).all(|row| offsets[row] == offsets[row + 1])
}
