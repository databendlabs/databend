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

//! Exact stored-representation equality for `ScalarRef` and `Column`.
//!
//! SQL value equality (`=` / `equal_null`) intentionally equates distinct stored values for types
//! whose logical ordering is coarser than their physical representation:
//! - `Interval`: `'1 month'` (`1m 0d 0us`) vs `'30 days'` (`0m 30d 0us`), `'1 day'` vs `'24 hours'`;
//! - `TimestampTz`: `'2024-01-31 00:00:00+00:00'` vs `'2024-01-31 08:00:00+08:00'`;
//! - `Variant`: JSONB `25` vs `25.00`, `[3]` vs `[3.0]`;
//! - `Float32` / `Float64` (and `Vector(Float32)`): `-0.0` vs `+0.0`, and `NaN` bit patterns;
//! - `Geometry` / `Geography`: raw WKB byte representation.
//!
//! Storage dirty-page detection (`MutationInPlace`) and change-tracking (`StreamMode::Standard`)
//! must compare the stored representation rather than SQL `=` so real mutations are never dropped.

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;

use crate::Column;
use crate::ScalarRef;
use crate::types::decimal::DecimalColumn;
use crate::types::decimal::DecimalScalar;
use crate::types::decimal::DecimalSize;
use crate::types::geography::GeographyRef;
use crate::types::i256;
use crate::types::nullable::NullableColumn;
use crate::types::number::NumberColumn;
use crate::types::number::NumberScalar;
use crate::types::vector::VectorScalarRef;

impl ScalarRef<'_> {
    /// Returns true iff `self` and `other` have the exact same stored physical representation
    /// (treating two `NULL`s as identical).
    pub fn same_stored_value(&self, other: &ScalarRef<'_>) -> bool {
        match (self, other) {
            (ScalarRef::Null, ScalarRef::Null)
            | (ScalarRef::EmptyArray, ScalarRef::EmptyArray)
            | (ScalarRef::EmptyMap, ScalarRef::EmptyMap) => true,
            (
                ScalarRef::Number(NumberScalar::Float32(left)),
                ScalarRef::Number(NumberScalar::Float32(right)),
            ) => left.to_bits() == right.to_bits(),
            (
                ScalarRef::Number(NumberScalar::Float64(left)),
                ScalarRef::Number(NumberScalar::Float64(right)),
            ) => left.to_bits() == right.to_bits(),
            (ScalarRef::Number(left), ScalarRef::Number(right)) => left == right,
            (ScalarRef::Decimal(left), ScalarRef::Decimal(right)) => {
                decimal_scalar_parts(left) == decimal_scalar_parts(right)
            }
            (ScalarRef::Boolean(left), ScalarRef::Boolean(right)) => left == right,
            (ScalarRef::String(left), ScalarRef::String(right)) => left == right,
            (ScalarRef::Timestamp(left), ScalarRef::Timestamp(right))
            | (ScalarRef::TimestampNtz(left), ScalarRef::TimestampNtz(right)) => left == right,
            (ScalarRef::Date(left), ScalarRef::Date(right)) => left == right,
            // Compare packed `(offset, timestamp)` i128 rather than UTC timestamp only.
            (ScalarRef::TimestampTz(left), ScalarRef::TimestampTz(right)) => left.0 == right.0,
            // Compare packed `(months, days, microseconds)` i128 rather than `total_micros()`.
            (ScalarRef::Interval(left), ScalarRef::Interval(right)) => left.0 == right.0,
            (ScalarRef::Binary(left), ScalarRef::Binary(right))
            | (ScalarRef::Bitmap(left), ScalarRef::Bitmap(right))
            | (ScalarRef::Variant(left), ScalarRef::Variant(right))
            | (ScalarRef::Geometry(left), ScalarRef::Geometry(right))
            | (
                ScalarRef::Geography(GeographyRef(left)),
                ScalarRef::Geography(GeographyRef(right)),
            ) => left == right,
            (
                ScalarRef::Vector(VectorScalarRef::Int8(left)),
                ScalarRef::Vector(VectorScalarRef::Int8(right)),
            ) => left == right,
            (
                ScalarRef::Vector(VectorScalarRef::Float32(left)),
                ScalarRef::Vector(VectorScalarRef::Float32(right)),
            ) => {
                left.len() == right.len()
                    && left
                        .iter()
                        .zip(*right)
                        .all(|(l, r)| l.to_bits() == r.to_bits())
            }
            (ScalarRef::Opaque(left), ScalarRef::Opaque(right)) => left == right,
            (ScalarRef::Tuple(left), ScalarRef::Tuple(right)) => {
                left.len() == right.len()
                    && left
                        .iter()
                        .zip(right.iter())
                        .all(|(l, r)| l.same_stored_value(r))
            }
            (ScalarRef::Array(left), ScalarRef::Array(right))
            | (ScalarRef::Map(left), ScalarRef::Map(right)) => {
                left.len() == right.len() && left.same_stored_values(right).null_count() == 0
            }
            _ => false,
        }
    }
}

impl Column {
    /// Element-wise stored-representation equality between two equal-length columns (NULL-safe:
    /// `NULL` matches `NULL` and differs from any non-NULL value).
    pub fn same_stored_values(&self, other: &Self) -> Bitmap {
        assert_eq!(self.len(), other.len());
        let len = self.len();
        if len == 0 {
            return Bitmap::new();
        }
        match (self, other) {
            (Column::Encoded(left), right) => left.decode().same_stored_values(right),
            (left, Column::Encoded(right)) => left.same_stored_values(&right.decode()),
            (Column::Null { .. }, Column::Null { .. })
            | (Column::EmptyArray { .. }, Column::EmptyArray { .. })
            | (Column::EmptyMap { .. }, Column::EmptyMap { .. }) => Bitmap::new_constant(true, len),
            (Column::Null { .. }, Column::Nullable(right)) => !right.validity(),
            (Column::Nullable(left), Column::Null { .. }) => !left.validity(),
            (Column::Null { .. }, _) | (_, Column::Null { .. }) => Bitmap::new_constant(false, len),
            (Column::Nullable(left), Column::Nullable(right)) => same_nullable_columns(left, right),
            (Column::Nullable(left), right) => {
                let inner_eq = left.column().same_stored_values(right);
                left.validity() & &inner_eq
            }
            (left, Column::Nullable(right)) => {
                let inner_eq = left.same_stored_values(right.column());
                right.validity() & &inner_eq
            }
            (Column::Boolean(left), Column::Boolean(right)) => !&(left ^ right),
            (Column::Date(left), Column::Date(right)) => eq_slice(left, right),
            (Column::Timestamp(left), Column::Timestamp(right))
            | (Column::TimestampNtz(left), Column::TimestampNtz(right)) => eq_slice(left, right),
            (Column::TimestampTz(left), Column::TimestampTz(right)) => {
                Bitmap::from_trusted_len_iter(
                    left.iter().zip(right.iter()).map(|(l, r)| l.0 == r.0),
                )
            }
            (Column::Interval(left), Column::Interval(right)) => Bitmap::from_trusted_len_iter(
                left.iter().zip(right.iter()).map(|(l, r)| l.0 == r.0),
            ),
            (Column::Number(left), Column::Number(right)) => same_number_columns(left, right, len),
            (Column::Decimal(left), Column::Decimal(right)) => {
                same_decimal_columns(left, right, len)
            }
            (Column::String(left), Column::String(right)) => Bitmap::from_trusted_len_iter(
                (0..len).map(|i| unsafe { left.index_unchecked(i) == right.index_unchecked(i) }),
            ),
            (Column::Binary(left), Column::Binary(right))
            | (Column::Bitmap(left), Column::Bitmap(right))
            | (Column::Variant(left), Column::Variant(right))
            | (Column::Geometry(left), Column::Geometry(right)) => Bitmap::from_trusted_len_iter(
                (0..len).map(|i| unsafe { left.index_unchecked(i) == right.index_unchecked(i) }),
            ),
            (Column::Tuple(left), Column::Tuple(right)) if left.len() == right.len() => {
                let mut acc = Bitmap::new_constant(true, len);
                for (l_field, r_field) in left.iter().zip(right.iter()) {
                    acc = &acc & &l_field.same_stored_values(r_field);
                    if acc.null_count() == len {
                        break;
                    }
                }
                acc
            }
            (left, right) => Bitmap::from_trusted_len_iter((0..len).map(|i| unsafe {
                left.index_unchecked(i)
                    .same_stored_value(&right.index_unchecked(i))
            })),
        }
    }

    /// Element-wise stored-representation equality between `self` and a scalar `other`.
    pub fn same_stored_values_with_scalar(&self, other: &ScalarRef<'_>) -> Bitmap {
        let len = self.len();
        if len == 0 {
            return Bitmap::new();
        }
        match (self, other) {
            (Column::Encoded(col), scalar) => col.decode().same_stored_values_with_scalar(scalar),
            (Column::Null { .. }, ScalarRef::Null) => Bitmap::new_constant(true, len),
            (Column::Null { .. }, _) => Bitmap::new_constant(false, len),
            (Column::Nullable(col), ScalarRef::Null) => !col.validity(),
            (Column::Nullable(col), scalar) => {
                let inner_eq = col.column().same_stored_values_with_scalar(scalar);
                col.validity() & &inner_eq
            }
            (_, ScalarRef::Null) => Bitmap::new_constant(false, len),
            (col, scalar) => Bitmap::from_trusted_len_iter(
                (0..len).map(|i| unsafe { col.index_unchecked(i).same_stored_value(scalar) }),
            ),
        }
    }
}

fn same_nullable_columns(
    left: &NullableColumn<crate::types::AnyType>,
    right: &NullableColumn<crate::types::AnyType>,
) -> Bitmap {
    let len = left.len();
    let both_null = &(!left.validity()) & &(!right.validity());
    if both_null.null_count() == 0 {
        return both_null;
    }
    let both_valid = left.validity() & right.validity();
    if both_valid.null_count() == len {
        return both_null;
    }
    let inner_eq = left.column().same_stored_values(right.column());
    &both_null | &(&both_valid & &inner_eq)
}

fn eq_slice<T: PartialEq>(left: &[T], right: &[T]) -> Bitmap {
    let mut out = MutableBitmap::with_capacity(left.len());
    for (l, r) in left.iter().zip(right.iter()) {
        // SAFETY: pre-allocated exact capacity `left.len()`.
        unsafe { out.push_unchecked(l == r) };
    }
    out.into()
}

fn same_number_columns(left: &NumberColumn, right: &NumberColumn, len: usize) -> Bitmap {
    match (left, right) {
        (NumberColumn::UInt8(l), NumberColumn::UInt8(r)) => eq_slice(l, r),
        (NumberColumn::UInt16(l), NumberColumn::UInt16(r)) => eq_slice(l, r),
        (NumberColumn::UInt32(l), NumberColumn::UInt32(r)) => eq_slice(l, r),
        (NumberColumn::UInt64(l), NumberColumn::UInt64(r)) => eq_slice(l, r),
        (NumberColumn::Int8(l), NumberColumn::Int8(r)) => eq_slice(l, r),
        (NumberColumn::Int16(l), NumberColumn::Int16(r)) => eq_slice(l, r),
        (NumberColumn::Int32(l), NumberColumn::Int32(r)) => eq_slice(l, r),
        (NumberColumn::Int64(l), NumberColumn::Int64(r)) => eq_slice(l, r),
        (NumberColumn::Float32(l), NumberColumn::Float32(r)) => Bitmap::from_trusted_len_iter(
            l.iter()
                .zip(r.iter())
                .map(|(a, b)| a.to_bits() == b.to_bits()),
        ),
        (NumberColumn::Float64(l), NumberColumn::Float64(r)) => Bitmap::from_trusted_len_iter(
            l.iter()
                .zip(r.iter())
                .map(|(a, b)| a.to_bits() == b.to_bits()),
        ),
        _ => Bitmap::new_constant(false, len),
    }
}

fn decimal_scalar_parts(d: &DecimalScalar) -> (i256, DecimalSize) {
    match *d {
        DecimalScalar::Decimal64(v, s) => (i256::from(v), s),
        DecimalScalar::Decimal128(v, s) => (i256::from(v), s),
        DecimalScalar::Decimal256(v, s) => (v, s),
    }
}

fn same_decimal_columns(left: &DecimalColumn, right: &DecimalColumn, len: usize) -> Bitmap {
    match (left, right) {
        (DecimalColumn::Decimal64(l, ls), DecimalColumn::Decimal64(r, rs)) if ls == rs => {
            eq_slice(l, r)
        }
        (DecimalColumn::Decimal128(l, ls), DecimalColumn::Decimal128(r, rs)) if ls == rs => {
            eq_slice(l, r)
        }
        (DecimalColumn::Decimal256(l, ls), DecimalColumn::Decimal256(r, rs)) if ls == rs => {
            eq_slice(l, r)
        }
        _ if left.size() == right.size() => Bitmap::from_trusted_len_iter((0..len).map(|i| {
            // SAFETY: `i < len == left.len() == right.len()`.
            let l = unsafe { left.index_unchecked(i) };
            let r = unsafe { right.index_unchecked(i) };
            decimal_scalar_parts(&l) == decimal_scalar_parts(&r)
        })),
        _ => Bitmap::new_constant(false, len),
    }
}
