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

use std::intrinsics::prefetch_read_data;

use bumpalo::Bump;
use databend_common_base::hints::assume;
use databend_common_column::bitmap::Bitmap;
use databend_common_io::deserialize_bitmap;
use databend_common_io::prelude::bincode_deserialize_from_slice;
use databend_common_io::prelude::bincode_serialize_into_buf;

use super::BATCH_SIZE;
use super::RowID;
use super::RowLayout;
use super::RowMut;
use super::RowPtr;
use super::hash_index::PREFETCH_DISTANCE;
use crate::BlockEntry;
use crate::Column;
use crate::ProjectedBlock;
use crate::Scalar;
use crate::types::AccessType;
use crate::types::AnyType;
use crate::types::ArgType;
use crate::types::BinaryType;
use crate::types::BooleanType;
use crate::types::DataType;
use crate::types::DateType;
use crate::types::DecimalDataKind;
use crate::types::DecimalScalar;
use crate::types::DecimalSize;
use crate::types::DecimalType;
use crate::types::DecimalView;
use crate::types::EncodedColumn;
use crate::types::IntervalType;
use crate::types::NumberColumn;
use crate::types::NumberDataType;
use crate::types::NumberScalar;
use crate::types::NumberType;
use crate::types::OpaqueColumn;
use crate::types::OpaqueType;
use crate::types::StringType;
use crate::types::TimestampNtzType;
use crate::types::TimestampType;
use crate::types::TimestampTzType;
use crate::types::decimal::Decimal;
use crate::types::decimal::DecimalColumn;
use crate::types::i256;
use crate::types::opaque::OpaqueScalar;
use crate::utils::bitmap::is_hybrid_encoding;
use crate::with_decimal_mapped_type;
use crate::with_number_mapped_type;
use crate::with_opaque_mapped_type;
use crate::with_opaque_size;
use crate::with_opaque_type;

/// The bytes the group values of the type take in a row, besides their validity.
pub(super) fn rowformat_size(data_type: &DataType) -> usize {
    visit_row_type(&data_type.remove_nullable(), RowSize)
}

/// Runs `$body` with `$T` the value type of a frame of reference / dictionary encodable
/// fixed size type, `$other` for other types.
macro_rules! with_encoded_fixed_size_type {
    ($data_type:expr, | $T:ident | $body:expr, $other:expr) => {
        match $data_type {
            DataType::Number(ty) => with_number_mapped_type!(|NUM| match ty {
                NumberDataType::NUM => {
                    type $T = NumberType<NUM>;
                    $body
                }
            }),
            DataType::Decimal(size) => with_decimal_mapped_type!(|D| match size.data_kind() {
                DecimalDataKind::D => {
                    type $T = DecimalType<D>;
                    $body
                }
            }),
            DataType::Date => {
                type $T = DateType;
                $body
            }
            DataType::Timestamp => {
                type $T = TimestampType;
                $body
            }
            DataType::TimestampNtz => {
                type $T = TimestampNtzType;
                $body
            }
            _ => $other,
        }
    };
}

/// Writes the selected rows of an encoded column, reading each value from the encoding.
/// `false` if the column cannot be read encoded, so it must be decoded.
unsafe fn serialize_encoded_to_rowformat(
    arena: &Bump,
    column: &EncodedColumn,
    select_vector: &[RowID],
    address: &mut [RowMut; BATCH_SIZE],
    offset: usize,
) -> bool {
    with_encoded_fixed_size_type!(
        &column.data_type(),
        |T| {
            let Some(view) = T::try_downcast_encoded(column) else {
                return false;
            };
            for row in select_vector {
                unsafe { address[*row].write(offset, &view.index_unchecked(row.to_usize())) };
            }
        },
        {
            let view = match column.data_type() {
                DataType::String => StringType::try_downcast_encoded(column),
                _ => None,
            };
            let Some(view) = view else {
                return false;
            };
            for row in select_vector {
                let data = arena.alloc_str(unsafe { view.index_unchecked(row.to_usize()) });
                unsafe { address[*row].write_bytes(offset, data.as_bytes()) };
            }
        }
    );
    true
}

pub(super) unsafe fn serialize_column_to_rowformat(
    arena: &Bump,
    column: &Column,
    select_vector: &[RowID],
    address: &mut [RowMut; BATCH_SIZE],
    offset: usize,
    scratch: &mut Vec<u8>,
) {
    match column {
        Column::Encoded(c) => unsafe {
            if !serialize_encoded_to_rowformat(arena, c, select_vector, address, offset) {
                serialize_column_to_rowformat(
                    arena,
                    &c.decode(),
                    select_vector,
                    address,
                    offset,
                    scratch,
                )
            }
        },
        Column::Null { .. } | Column::EmptyArray { .. } | Column::EmptyMap { .. } => {}
        Column::Number(v) => with_number_mapped_type!(|NUM_TYPE| match v {
            NumberColumn::NUM_TYPE(buffer) => {
                for row in select_vector {
                    address[*row].write(offset, &buffer[*row]);
                }
            }
        }),
        Column::Decimal(decimal_column) => {
            with_decimal_mapped_type!(|F| match decimal_column {
                DecimalColumn::F(buffer, size) => {
                    with_decimal_mapped_type!(|T| match size.data_kind() {
                        DecimalDataKind::T => {
                            serialize_fixed_size_column_to_rowformat::<DecimalView<F, T>>(
                                buffer,
                                select_vector,
                                address,
                                offset,
                            );
                        }
                    });
                }
            });
        }
        Column::Boolean(v) => {
            if v.null_count() == 0 || v.null_count() == v.len() {
                let val: u8 = if v.null_count() == 0 { 1 } else { 0 };
                // faster path
                for row in select_vector {
                    unsafe {
                        address[*row].write_u8(offset, val);
                    }
                }
            } else {
                for row in select_vector {
                    unsafe {
                        address[*row].write_u8(offset, v.get_bit(row.to_usize()) as u8);
                    }
                }
            }
        }
        Column::Bitmap(v) => {
            for &index in select_vector {
                let value = unsafe { v.index_unchecked(index.to_usize()) };
                let normalized = if is_hybrid_encoding(value) {
                    value
                } else {
                    match deserialize_bitmap(value) {
                        Ok(bitmap) => {
                            scratch.clear();
                            // Safe unwrap: serialize_into writes into Vec<u8>.
                            bitmap.serialize_into(&mut *scratch).unwrap();
                            scratch.as_slice()
                        }
                        Err(_) => value,
                    }
                };
                let data = arena.alloc_slice_copy(normalized);
                unsafe {
                    address[index].write_bytes(offset, data);
                }
            }
        }
        Column::Binary(v) | Column::Variant(v) | Column::Geometry(v) => {
            for &index in select_vector {
                let data = arena.alloc_slice_copy(unsafe { v.index_unchecked(index.to_usize()) });
                unsafe {
                    address[index].write_bytes(offset, data);
                }
            }
        }
        Column::String(v) => {
            for row in select_vector {
                let data = arena.alloc_str(unsafe { v.index_unchecked(row.to_usize()) });
                unsafe {
                    address[*row].write_bytes(offset, data.as_bytes());
                }
            }
        }
        Column::Timestamp(buffer) => {
            for row in select_vector {
                unsafe {
                    address[*row].write(offset, &buffer[*row]);
                }
            }
        }
        Column::TimestampNtz(buffer) => {
            for row in select_vector {
                unsafe {
                    address[*row].write(offset, &buffer[*row]);
                }
            }
        }
        Column::Date(buffer) => {
            for row in select_vector {
                unsafe {
                    address[*row].write(offset, &buffer[*row]);
                }
            }
        }
        Column::TimestampTz(buffer) => {
            for row in select_vector {
                unsafe {
                    address[*row].write(offset, &buffer[*row]);
                }
            }
        }
        Column::Interval(buffer) => {
            for row in select_vector {
                unsafe {
                    address[*row].write(offset, &buffer[*row]);
                }
            }
        }
        Column::Nullable(c) => unsafe {
            serialize_column_to_rowformat(
                arena,
                c.column(),
                select_vector,
                address,
                offset,
                scratch,
            )
        },

        other @ (Column::Array(_)
        | Column::Map(_)
        | Column::Tuple(_)
        | Column::Vector(_)
        | Column::Geography(_)) => {
            for row in select_vector {
                let s = unsafe { other.index_unchecked(row.to_usize()) }.to_owned();
                scratch.clear();
                bincode_serialize_into_buf(scratch, &s).unwrap();

                let data = arena.alloc_slice_copy(scratch);
                unsafe {
                    address[*row].write_bytes(offset, data);
                }
            }
        }
        Column::Opaque(column) => with_opaque_mapped_type!(|T| match column {
            OpaqueColumn::T(buffer) => unsafe {
                serialize_fixed_size_column_to_rowformat::<OpaqueType<T>>(
                    buffer,
                    select_vector,
                    address,
                    offset,
                );
            },
        }),
    }
}

pub(super) unsafe fn serialize_const_column_to_rowformat(
    arena: &Bump,
    scalar: &Scalar,
    data_type: &DataType,
    select_vector: &[RowID],
    address: &mut [RowMut; BATCH_SIZE],
    offset: usize,
    scratch: &mut Vec<u8>,
) {
    unsafe {
        match scalar {
            Scalar::Null => {
                if let Some(deref!(data_type)) = data_type.as_nullable() {
                    serialize_const_column_to_rowformat(
                        arena,
                        &Scalar::default_value(data_type),
                        data_type,
                        select_vector,
                        address,
                        offset,
                        scratch,
                    )
                }
            }
            Scalar::EmptyArray | Scalar::EmptyMap => (),
            Scalar::Number(number_scalar) => {
                with_number_mapped_type!(|NUM_TYPE| match number_scalar {
                    NumberScalar::NUM_TYPE(value) => {
                        for row in select_vector {
                            address[*row].write(offset, value);
                        }
                    }
                })
            }
            Scalar::Decimal(decimal_scalar) => {
                let size = decimal_scalar.size();
                with_decimal_mapped_type!(|T| match size.data_kind() {
                    DecimalDataKind::T => {
                        let value: T = decimal_scalar.as_decimal();
                        for row in select_vector {
                            address[*row].write(offset, &value);
                        }
                    }
                })
            }
            Scalar::Boolean(value) => {
                let value = if *value { 1 } else { 0 };
                for row in select_vector {
                    address[*row].write_u8(offset, value);
                }
            }
            Scalar::Timestamp(value) => {
                for row in select_vector {
                    address[*row].write(offset, value);
                }
            }
            Scalar::TimestampNtz(value) => {
                for row in select_vector {
                    address[*row].write(offset, value);
                }
            }
            Scalar::Date(value) => {
                for row in select_vector {
                    address[*row].write(offset, value);
                }
            }
            Scalar::TimestampTz(value) => {
                for row in select_vector {
                    address[*row].write(offset, value);
                }
            }
            Scalar::Interval(value) => {
                for row in select_vector {
                    address[*row].write(offset, value);
                }
            }
            Scalar::String(value) => {
                let data = arena.alloc_str(value);
                let bytes = data.as_bytes();
                for row in select_vector {
                    address[*row].write_bytes(offset, bytes);
                }
            }
            Scalar::Binary(value)
            | Scalar::Bitmap(value)
            | Scalar::Variant(value)
            | Scalar::Geometry(value) => {
                let data = arena.alloc_slice_copy(value);
                for row in select_vector {
                    address[*row].write_bytes(offset, data);
                }
            }
            other @ (Scalar::Array(_)
            | Scalar::Map(_)
            | Scalar::Tuple(_)
            | Scalar::Vector(_)
            | Scalar::Geography(_)) => {
                scratch.clear();
                bincode_serialize_into_buf(scratch, other).unwrap();
                let data = arena.alloc_slice_copy(scratch);
                for row in select_vector {
                    address[*row].write_bytes(offset, data);
                }
            }
            Scalar::Opaque(scalar) => with_opaque_type!(|T| match scalar {
                OpaqueScalar::T(value) => {
                    for row in select_vector {
                        address[*row].write(offset, value);
                    }
                }
            }),
        }
    }
}

unsafe fn serialize_fixed_size_column_to_rowformat<T>(
    column: &T::Column,
    select_vector: &[RowID],
    address: &mut [RowMut; BATCH_SIZE],
    offset: usize,
) where
    T: AccessType<Scalar: Copy>,
{
    unsafe {
        for row in select_vector {
            let val = T::index_column_unchecked_scalar(column, row.to_usize());
            address[*row].write(offset, &val);
        }
    }
}

pub struct CompareState<'a> {
    pub(super) address: &'a [RowPtr; BATCH_SIZE],
    pub(super) compare: &'a mut [RowID; BATCH_SIZE],
    pub(super) no_matched: &'a mut [RowID; BATCH_SIZE],
}

impl<'s> CompareState<'s> {
    pub(super) fn row_match_entries(
        mut self,
        entries: ProjectedBlock,
        row_layout: &RowLayout,
        (mut count, mut no_match_count): (usize, usize),
    ) -> usize {
        for ((entry, col_offset), validity_offset) in entries
            .iter()
            .zip(row_layout.group_offsets.iter())
            .zip(row_layout.validity_offsets.iter())
        {
            if matches!(
                entry.data_type(),
                DataType::Null | DataType::EmptyMap | DataType::EmptyArray
            ) {
                continue;
            }

            (count, no_match_count) = self.match_entry(
                entry,
                *col_offset,
                *validity_offset,
                (count, no_match_count),
            );

            // no row matches
            if count == 0 {
                return no_match_count;
            }
        }
        no_match_count
    }

    fn match_entry(
        &mut self,
        entry: &BlockEntry,
        col_offset: usize,
        validity_offset: usize,
        counts: (usize, usize),
    ) -> (usize, usize) {
        match entry {
            BlockEntry::Const(scalar, DataType::Nullable(_), _) => {
                if scalar.is_null() {
                    self.match_with(counts, |_, row_ptr| unsafe {
                        !row_ptr.read_bool(validity_offset)
                    })
                } else {
                    let counts = self.match_with(counts, |_, row_ptr| unsafe {
                        row_ptr.read_bool(validity_offset)
                    });
                    self.match_const_column(scalar, col_offset, counts)
                }
            }
            BlockEntry::Const(scalar, _, _) => self.match_const_column(scalar, col_offset, counts),
            BlockEntry::Column(column) => match column {
                Column::Nullable(c) => {
                    if c.validity().null_count() == 0 {
                        let counts = self.match_with(counts, |_, row_ptr| unsafe {
                            row_ptr.read_bool(validity_offset)
                        });
                        self.match_column(c.column(), col_offset, None, counts)
                    } else if c.validity().true_count() == 0 {
                        self.match_with(counts, |_, row_ptr| unsafe {
                            !row_ptr.read_bool(validity_offset)
                        })
                    } else {
                        self.match_column(
                            c.column(),
                            col_offset,
                            Some((c.validity(), validity_offset)),
                            counts,
                        )
                    }
                }
                column => self.match_column(column, col_offset, None, counts),
            },
        }
    }

    fn match_column(
        &mut self,
        col: &Column,
        col_offset: usize,
        validity: Option<(&Bitmap, usize)>,
        counts: (usize, usize),
    ) -> (usize, usize) {
        match col {
            Column::Encoded(c) => match self.match_encoded(c, col_offset, validity, counts) {
                Some(counts) => counts,
                None => self.match_column(&c.decode(), col_offset, validity, counts),
            },
            Column::EmptyArray { .. } | Column::EmptyMap { .. } => {
                self.match_validity_with(counts, validity, |_, _| true)
            }
            Column::Number(v) => with_number_mapped_type!(|NUM_TYPE| match v {
                NumberColumn::NUM_TYPE(buffer) => {
                    self.match_column_type::<NumberType<NUM_TYPE>>(
                        buffer, col_offset, validity, counts,
                    )
                }
            }),
            Column::Decimal(decimal_column) => {
                with_decimal_mapped_type!(|F| match decimal_column {
                    DecimalColumn::F(buffer, size) => {
                        with_decimal_mapped_type!(|T| match size.data_kind() {
                            DecimalDataKind::T => {
                                self.match_column_type::<DecimalView<F, T>>(
                                    buffer, col_offset, validity, counts,
                                )
                            }
                        })
                    }
                })
            }
            Column::Boolean(v) => {
                self.match_column_type::<BooleanType>(v, col_offset, validity, counts)
            }
            Column::Timestamp(buffer) => {
                self.match_column_type::<TimestampType>(buffer, col_offset, validity, counts)
            }
            Column::TimestampNtz(buffer) => {
                self.match_column_type::<TimestampNtzType>(buffer, col_offset, validity, counts)
            }
            Column::TimestampTz(buffer) => {
                self.match_column_type::<TimestampTzType>(buffer, col_offset, validity, counts)
            }
            Column::Date(buffer) => {
                self.match_column_type::<DateType>(buffer, col_offset, validity, counts)
            }
            Column::Interval(buffer) => {
                self.match_column_type::<IntervalType>(buffer, col_offset, validity, counts)
            }
            Column::String(str_view) => {
                self.match_validity_with(counts, validity, |row, row_ptr| unsafe {
                    row_ptr.eq_string_view(col_offset, str_view, *row)
                })
            }
            Column::Bitmap(v) | Column::Binary(v) | Column::Variant(v) | Column::Geometry(v) => {
                self.match_validity_with(counts, validity, |row, row_ptr| unsafe {
                    let value = BinaryType::index_column_unchecked(v, row.to_usize());
                    row_ptr.is_bytes_eq(col_offset, value)
                })
            }
            Column::Nullable(_) | Column::Null { .. } => unreachable!(),
            column @ (Column::Array(_)
            | Column::Map(_)
            | Column::Tuple(_)
            | Column::Vector(_)
            | Column::Geography(_)) => {
                self.match_validity_with(counts, validity, |row, row_ptr| {
                    let value = unsafe { AnyType::index_column_unchecked(column, row.to_usize()) };
                    let scalar = unsafe { row_ptr.read_bytes(col_offset) };
                    let scalar: Scalar = bincode_deserialize_from_slice(scalar).unwrap();

                    scalar.as_ref() == value
                })
            }
            Column::Opaque(column) => with_opaque_mapped_type!(|T| match column {
                OpaqueColumn::T(buffer) => {
                    self.match_column_type::<OpaqueType<T>>(buffer, col_offset, validity, counts)
                }
            }),
        }
    }

    /// Compares the rows of an encoded column, reading each value from the encoding. `None` if
    /// the column cannot be read encoded, so it must be decoded.
    fn match_encoded(
        &mut self,
        col: &EncodedColumn,
        col_offset: usize,
        validity: Option<(&Bitmap, usize)>,
        counts: (usize, usize),
    ) -> Option<(usize, usize)> {
        Some(with_encoded_fixed_size_type!(
            &col.data_type(),
            |T| {
                let view = T::try_downcast_encoded(col)?;
                self.match_validity_with(counts, validity, |row, row_ptr| unsafe {
                    let value = view.index_unchecked(row.to_usize());
                    let scalar = row_ptr.read::<<T as AccessType>::Scalar>(col_offset);
                    T::to_scalar_ref(&scalar) == value
                })
            },
            {
                let view = match col.data_type() {
                    DataType::String => StringType::try_downcast_encoded(col)?,
                    _ => return None,
                };
                self.match_validity_with(counts, validity, |row, row_ptr| unsafe {
                    let value = view.index_unchecked(row.to_usize());
                    row_ptr.is_bytes_eq(col_offset, value.as_bytes())
                })
            }
        ))
    }

    fn match_const_column(
        &mut self,
        scalar: &Scalar,
        col_offset: usize,
        counts: (usize, usize),
    ) -> (usize, usize) {
        match scalar {
            Scalar::Null => unreachable!(),
            // Nothing is stored in the row, see `rowformat_size`: a nullable constant only has
            // its validity, which `match_entry` has compared.
            Scalar::EmptyArray | Scalar::EmptyMap => counts,
            Scalar::Number(scalar) => with_number_mapped_type!(|NUM_TYPE| match scalar {
                NumberScalar::NUM_TYPE(scalar) => {
                    self.match_scalar_type::<NumberType<NUM_TYPE>>(scalar, col_offset, counts)
                }
            }),
            Scalar::Decimal(scalar) => {
                with_decimal_mapped_type!(|F| match scalar {
                    DecimalScalar::F(scalar, size) => {
                        with_decimal_mapped_type!(|T| match size.data_kind() {
                            DecimalDataKind::T => {
                                self.match_scalar_type::<DecimalView<F, T>>(
                                    &scalar.as_decimal(),
                                    col_offset,
                                    counts,
                                )
                            }
                        })
                    }
                })
            }
            Scalar::Boolean(value) => {
                self.match_scalar_type::<BooleanType>(value, col_offset, counts)
            }
            Scalar::Timestamp(value) => {
                self.match_scalar_type::<TimestampType>(value, col_offset, counts)
            }
            Scalar::TimestampNtz(value) => {
                self.match_scalar_type::<TimestampNtzType>(value, col_offset, counts)
            }
            Scalar::TimestampTz(value) => {
                self.match_scalar_type::<TimestampTzType>(value, col_offset, counts)
            }
            Scalar::Date(value) => self.match_scalar_type::<DateType>(value, col_offset, counts),
            Scalar::Interval(value) => {
                self.match_scalar_type::<IntervalType>(value, col_offset, counts)
            }
            Scalar::String(value) => self.match_with(counts, |_, row_ptr| unsafe {
                row_ptr.is_bytes_eq(col_offset, value.as_bytes())
            }),
            Scalar::Bitmap(v) | Scalar::Binary(v) | Scalar::Variant(v) | Scalar::Geometry(v) => {
                self.match_with(counts, |_, row_ptr| unsafe {
                    row_ptr.is_bytes_eq(col_offset, v)
                })
            }
            Scalar::Array(_)
            | Scalar::Map(_)
            | Scalar::Tuple(_)
            | Scalar::Vector(_)
            | Scalar::Geography(_) => self.match_with(counts, |_, row_ptr| {
                let row_data = unsafe { row_ptr.read_bytes(col_offset) };
                let stored: Scalar = bincode_deserialize_from_slice(row_data).unwrap();
                &stored == scalar
            }),
            Scalar::Opaque(scalar) => with_opaque_mapped_type!(|T| match scalar {
                OpaqueScalar::T(value) => {
                    self.match_scalar_type::<OpaqueType<T>>(value, col_offset, counts)
                }
            }),
        }
    }

    fn match_scalar_type<T>(
        &mut self,
        value: &T::Scalar,
        col_offset: usize,
        counts: (usize, usize),
    ) -> (usize, usize)
    where
        T: AccessType,
    {
        self.match_with(counts, |_, row_ptr| unsafe {
            let scalar = row_ptr.read::<T::Scalar>(col_offset);
            scalar == *value
        })
    }

    fn match_column_type<T>(
        &mut self,
        col: &T::Column,
        col_offset: usize,
        validity: Option<(&Bitmap, usize)>,
        counts: (usize, usize),
    ) -> (usize, usize)
    where
        T: AccessType,
        for<'a, 'b> T::ScalarRef<'a>: PartialEq<T::ScalarRef<'b>>,
    {
        self.match_validity_with(counts, validity, |row, row_ptr| unsafe {
            let value = T::index_column_unchecked(col, row.to_usize());
            let scalar = row_ptr.read::<T::Scalar>(col_offset);
            let scalar = T::to_scalar_ref(&scalar);
            scalar == value
        })
    }

    fn match_with<F>(
        &mut self,
        (count, mut no_match_count): (usize, usize),
        compare_fn: F,
    ) -> (usize, usize)
    where
        F: Fn(&RowID, &RowPtr) -> bool,
    {
        assume(count <= self.compare.len());
        let mut matched = 0;
        for i in 0..count {
            // The rows met by their tags are anywhere in the payload: fetch the rows ahead while
            // comparing the current one. The columns after the first find them in the caches.
            if let Some(ahead) = self.compare[..count].get(i + PREFETCH_DISTANCE) {
                prefetch_read_data::<_, 3>(self.address[*ahead].as_ptr());
            }
            let row = &self.compare[i];
            if compare_fn(row, &self.address[*row]) {
                if i != matched {
                    self.compare[matched] = *row;
                }
                matched += 1;
            } else {
                self.no_matched[no_match_count] = *row;
                no_match_count += 1;
            }
        }
        (matched, no_match_count)
    }

    fn match_validity_with<F>(
        &mut self,
        counts: (usize, usize),
        validity: Option<(&Bitmap, usize)>,
        compare_fn: F,
    ) -> (usize, usize)
    where
        F: Fn(&RowID, &RowPtr) -> bool,
    {
        if let Some((validity, offset)) = validity {
            self.match_with(counts, |row, row_ptr| {
                let a = unsafe { validity.get_bit_unchecked(row.to_usize()) };
                let b = unsafe { row_ptr.read_bool(offset) };
                match (a, b) {
                    (true, true) => compare_fn(row, row_ptr),
                    (false, false) => true,
                    _ => false,
                }
            })
        } else {
            self.match_with(counts, compare_fn)
        }
    }

    /// Like `row_match_entries`, with the group values of `rows`, rows of a payload with the same
    /// group types.
    pub(super) fn row_match_rows(
        mut self,
        rows: &[RowPtr; BATCH_SIZE],
        group_types: &[DataType],
        row_layout: &RowLayout,
        mut counts: (usize, usize),
    ) -> usize {
        for ((data_type, offset), validity_offset) in group_types
            .iter()
            .zip(row_layout.group_offsets.iter())
            .zip(row_layout.validity_offsets.iter())
        {
            let validity = data_type.is_nullable().then_some(*validity_offset);
            counts = self.match_rows(
                rows,
                &data_type.remove_nullable(),
                *offset,
                validity,
                counts,
            );
            if counts.0 == 0 {
                break;
            }
        }
        counts.1
    }

    fn match_rows(
        &mut self,
        rows: &[RowPtr; BATCH_SIZE],
        data_type: &DataType,
        offset: usize,
        validity: Option<usize>,
        counts: (usize, usize),
    ) -> (usize, usize) {
        visit_row_type(data_type, MatchRows {
            compare: self,
            rows,
            offset,
            validity,
            counts,
        })
    }

    fn match_rows_with<F>(
        &mut self,
        rows: &[RowPtr; BATCH_SIZE],
        validity: Option<usize>,
        counts: (usize, usize),
        eq: F,
    ) -> (usize, usize)
    where
        F: Fn(&RowPtr, &RowPtr) -> bool,
    {
        match validity {
            None => self.match_with(counts, |row, row_ptr| eq(row_ptr, &rows[*row])),
            Some(validity) => self.match_with(counts, |row, row_ptr| {
                let other = &rows[*row];
                let valid = unsafe { row_ptr.read_bool(validity) };
                valid == unsafe { other.read_bool(validity) } && (!valid || eq(row_ptr, other))
            }),
        }
    }
}

/// How the group values of a type, not nullable, are stored in a row. `visit_row_type` decides
/// it for every type, `rowformat_size` and the readers of the rows follow it, and the writers
/// and comparisons by column or scalar must agree with it.
pub(super) trait RowTypeVisitor {
    type Output;

    /// Nothing, for `Null`, `EmptyArray` and `EmptyMap`.
    fn visit_empty(self, data_type: &DataType) -> Self::Output;

    /// The `T::Scalar` value.
    fn visit_fixed<T: ArgType>(self) -> Self::Output;

    /// The `Num` value.
    fn visit_decimal<Num: Decimal>(self, size: DecimalSize) -> Self::Output;

    /// Length and address of the bytes in the payload arena.
    fn visit_bytes(self, data_type: &DataType) -> Self::Output;

    /// Length and address of the bincode-serialized scalar in the payload arena.
    fn visit_serialized(self, data_type: &DataType) -> Self::Output;
}

pub(super) fn visit_row_type<V: RowTypeVisitor>(data_type: &DataType, visitor: V) -> V::Output {
    match data_type {
        DataType::Null | DataType::EmptyArray | DataType::EmptyMap => {
            visitor.visit_empty(data_type)
        }
        DataType::Boolean => visitor.visit_fixed::<BooleanType>(),
        DataType::Number(number) => with_number_mapped_type!(|NUM_TYPE| match number {
            NumberDataType::NUM_TYPE => visitor.visit_fixed::<NumberType<NUM_TYPE>>(),
        }),
        DataType::Decimal(size) => match size.data_kind() {
            DecimalDataKind::Decimal64 => visitor.visit_decimal::<i64>(*size),
            DecimalDataKind::Decimal128 => visitor.visit_decimal::<i128>(*size),
            DecimalDataKind::Decimal256 => visitor.visit_decimal::<i256>(*size),
        },
        DataType::Timestamp => visitor.visit_fixed::<TimestampType>(),
        DataType::TimestampNtz => visitor.visit_fixed::<TimestampNtzType>(),
        DataType::TimestampTz => visitor.visit_fixed::<TimestampTzType>(),
        DataType::Date => visitor.visit_fixed::<DateType>(),
        DataType::Interval => visitor.visit_fixed::<IntervalType>(),
        DataType::Binary
        | DataType::String
        | DataType::Bitmap
        | DataType::Variant
        | DataType::Geometry => visitor.visit_bytes(data_type),
        DataType::Array(_)
        | DataType::Map(_)
        | DataType::Tuple(_)
        | DataType::Vector(_)
        | DataType::Geography => visitor.visit_serialized(data_type),
        // A state is the column of its physical type, and is stored as such.
        DataType::AggregateState(state) => visit_row_type(state.physical_type(), visitor),
        DataType::Opaque(size) => with_opaque_size!(|N| match *size {
            N => visitor.visit_fixed::<OpaqueType<N>>(),
            _ => unreachable!("Unsupported Opaque size: {size}"),
        }),
        DataType::Nullable(_) => unreachable!(),
        DataType::Generic(_) | DataType::StageLocation => {
            unreachable!("{data_type} is not a group key type")
        }
    }
}

struct RowSize;

impl RowTypeVisitor for RowSize {
    type Output = usize;

    fn visit_empty(self, _: &DataType) -> usize {
        0
    }

    fn visit_fixed<T: ArgType>(self) -> usize {
        size_of::<T::Scalar>()
    }

    fn visit_decimal<Num: Decimal>(self, _: DecimalSize) -> usize {
        size_of::<Num>()
    }

    fn visit_bytes(self, _: &DataType) -> usize {
        4 + 8
    }

    fn visit_serialized(self, _: &DataType) -> usize {
        4 + 8
    }
}

pub(super) struct IsInArena;

impl RowTypeVisitor for IsInArena {
    type Output = bool;

    fn visit_empty(self, _: &DataType) -> bool {
        false
    }

    fn visit_fixed<T: ArgType>(self) -> bool {
        false
    }

    fn visit_decimal<Num: Decimal>(self, _: DecimalSize) -> bool {
        false
    }

    fn visit_bytes(self, _: &DataType) -> bool {
        true
    }

    fn visit_serialized(self, _: &DataType) -> bool {
        true
    }
}

struct MatchRows<'a, 's> {
    compare: &'a mut CompareState<'s>,
    rows: &'a [RowPtr; BATCH_SIZE],
    offset: usize,
    validity: Option<usize>,
    counts: (usize, usize),
}

impl MatchRows<'_, '_> {
    fn match_with(self, eq: impl Fn(&RowPtr, &RowPtr) -> bool) -> (usize, usize) {
        self.compare
            .match_rows_with(self.rows, self.validity, self.counts, eq)
    }
}

impl RowTypeVisitor for MatchRows<'_, '_> {
    type Output = (usize, usize);

    fn visit_empty(self, _: &DataType) -> (usize, usize) {
        self.match_with(|_, _| true)
    }

    fn visit_fixed<T: ArgType>(self) -> (usize, usize) {
        let offset = self.offset;
        self.match_with(|a, b| unsafe {
            a.read::<T::Scalar>(offset) == b.read::<T::Scalar>(offset)
        })
    }

    fn visit_decimal<Num: Decimal>(self, _: DecimalSize) -> (usize, usize) {
        let offset = self.offset;
        self.match_with(|a, b| unsafe { a.read::<Num>(offset) == b.read::<Num>(offset) })
    }

    fn visit_bytes(self, _: &DataType) -> (usize, usize) {
        let offset = self.offset;
        self.match_with(|a, b| unsafe { a.is_bytes_eq(offset, b.read_bytes(offset)) })
    }

    fn visit_serialized(self, _: &DataType) -> (usize, usize) {
        let offset = self.offset;
        self.match_with(|a, b| unsafe {
            let (a, b) = (a.read_bytes(offset), b.read_bytes(offset));
            a == b || {
                let a: Scalar = bincode_deserialize_from_slice(a).unwrap();
                let b: Scalar = bincode_deserialize_from_slice(b).unwrap();
                a.as_ref() == b.as_ref()
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use databend_common_column::binary::BinaryColumnBuilder;
    use databend_common_io::HybridBitmap;
    use databend_common_io::deserialize_bitmap;
    use roaring::RoaringTreemap;

    use super::*;

    #[test]
    fn serialize_bitmap_rowformat_normalizes_legacy_bytes() {
        let values = [1_u64, 5, 42];

        let mut hybrid = HybridBitmap::new();
        for v in values {
            hybrid.insert(v);
        }
        let mut hybrid_bytes = Vec::new();
        hybrid.serialize_into(&mut hybrid_bytes).unwrap();

        let mut tree = RoaringTreemap::new();
        for v in values {
            tree.insert(v);
        }
        let mut legacy_bytes = Vec::new();
        tree.serialize_into(&mut legacy_bytes).unwrap();

        let mut builder =
            BinaryColumnBuilder::with_capacity(2, hybrid_bytes.len() + legacy_bytes.len());
        builder.put_slice(&hybrid_bytes);
        builder.commit_row();
        builder.put_slice(&legacy_bytes);
        builder.commit_row();
        let column = Column::Bitmap(builder.build());

        let arena = Bump::new();
        let row_size = rowformat_size(&DataType::Bitmap);

        let mut row0 = vec![0u8; row_size];
        let mut row1 = vec![0u8; row_size];
        let mut row_muts: [RowMut; BATCH_SIZE] =
            std::array::from_fn(|_| RowMut::new(std::ptr::NonNull::dangling().as_ptr()));
        row_muts[0] = RowMut::new(row0.as_mut_ptr());
        row_muts[1] = RowMut::new(row1.as_mut_ptr());

        let select_vector = [RowID::from(0), RowID::from(1)];
        let mut scratch = Vec::new();
        unsafe {
            serialize_column_to_rowformat(
                &arena,
                &column,
                &select_vector,
                &mut row_muts,
                0,
                &mut scratch,
            );
        }

        let row_refs = [RowPtr::new(row0.as_ptr()), RowPtr::new(row1.as_ptr())];
        let bytes0 = unsafe { row_refs[0].read_bytes(0) };
        let bytes1 = unsafe { row_refs[1].read_bytes(0) };

        assert_eq!(bytes0, bytes1);
        assert!(bytes0.starts_with(b"HB"));

        let decoded = deserialize_bitmap(bytes0).unwrap();
        assert_eq!(decoded.iter().collect::<Vec<_>>(), values);
    }
}
