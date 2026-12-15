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

use std::iter::Iterator;

use databend_common_column::bitmap::MutableBitmap;

use crate::Column;
use crate::types::geometry::GeometryType;
use crate::types::timestamp_ntz::TimestampNtzType;
use crate::types::timestamp_tz::TimestampTzType;
use crate::types::*;

pub trait FromData<D> {
    fn from_data(_: impl IntoIterator<Item = D>) -> Column;

    fn from_data_with_validity(d: impl IntoIterator<Item = D>, valids: Vec<bool>) -> Column {
        let column = Self::from_data(d);
        column.wrap_nullable(Some(valids.into()))
    }

    fn from_opt_data(_: impl IntoIterator<Item = Option<D>>) -> Column;
}

macro_rules! impl_from_data {
    ($T: ident) => {
        impl FromData<<$T as AccessType>::Scalar> for $T {
            fn from_data(d: impl IntoIterator<Item = <$T as AccessType>::Scalar>) -> Column {
                $T::upcast_column($T::column_from_iter(d.into_iter(), &[]))
            }

            fn from_opt_data(
                d: impl IntoIterator<Item = Option<<$T as AccessType>::Scalar>>,
            ) -> Column {
                type NT = NullableType<$T>;
                NT::upcast_column(NT::column_from_iter(d.into_iter(), &[]))
            }
        }
    };
}

impl_from_data! { Int8Type }
impl_from_data! { Int16Type }
impl_from_data! { Int32Type }
impl_from_data! { Int64Type }
impl_from_data! { UInt8Type }
impl_from_data! { UInt16Type }
impl_from_data! { UInt32Type }
impl_from_data! { UInt64Type }
impl_from_data! { Float32Type }
impl_from_data! { Float64Type }
impl_from_data! { BooleanType }
impl_from_data! { BinaryType }
impl_from_data! { StringType }
impl_from_data! { DateType }
impl_from_data! { TimestampType }
impl_from_data! { TimestampTzType }
impl_from_data! { TimestampNtzType }
impl_from_data! { VariantType }
impl_from_data! { BitmapType }
impl_from_data! { GeometryType }
impl_from_data! { GeographyType }
impl_from_data! { IntervalType }

impl<'a> FromData<&'a [u8]> for BinaryType {
    fn from_data(d: impl IntoIterator<Item = &'a [u8]>) -> Column {
        BinaryType::from_data(d.into_iter().map(|d| d.to_vec()))
    }

    fn from_opt_data(d: impl IntoIterator<Item = Option<&'a [u8]>>) -> Column {
        BinaryType::from_opt_data(d.into_iter().map(|d| d.map(|d| d.to_vec())))
    }
}

impl<'a> FromData<&'a str> for StringType {
    fn from_data(d: impl IntoIterator<Item = &'a str>) -> Column {
        StringType::from_data(d.into_iter().map(|d| d.to_string()))
    }

    fn from_opt_data(d: impl IntoIterator<Item = Option<&'a str>>) -> Column {
        StringType::from_opt_data(d.into_iter().map(|d| d.map(|d| d.to_string())))
    }
}

impl FromData<f32> for Float32Type {
    fn from_data(d: impl IntoIterator<Item = f32>) -> Column {
        Float32Type::from_data(d.into_iter().map(F32::from))
    }

    fn from_opt_data(d: impl IntoIterator<Item = Option<f32>>) -> Column {
        Float32Type::from_opt_data(d.into_iter().map(|d| d.map(F32::from)))
    }
}

impl FromData<f64> for Float64Type {
    fn from_data(d: impl IntoIterator<Item = f64>) -> Column {
        Float64Type::from_data(d.into_iter().map(F64::from))
    }

    fn from_opt_data(d: impl IntoIterator<Item = Option<f64>>) -> Column {
        Float64Type::from_opt_data(d.into_iter().map(|d| d.map(F64::from)))
    }
}

impl<T: Decimal> DecimalType<T> {
    pub fn from_data_with_size<D: AsRef<[T]>>(d: D, size: Option<DecimalSize>) -> Column {
        T::upcast_column(
            Self::column_from_iter(d.as_ref().iter().copied(), &[]),
            size.unwrap_or(T::default_decimal_size()),
        )
    }

    pub fn from_opt_data_with_size<D: AsRef<[Option<T>]>>(
        d: D,
        size: Option<DecimalSize>,
    ) -> Column {
        let mut validity = MutableBitmap::with_capacity(d.as_ref().len());
        let mut data = Vec::with_capacity(d.as_ref().len());
        for v in d.as_ref() {
            if let Some(v) = v {
                data.push(*v);
                validity.push(true);
            } else {
                data.push(T::default());
                validity.push(false);
            }
        }
        let col = Self::from_data_with_size(data, size);
        col.wrap_nullable(Some(validity.into()))
    }
}
