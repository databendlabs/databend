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
use std::fmt::Debug;
use std::iter::TrustedLen;
use std::marker::PhantomData;
use std::ops::Range;

use arrow_data::ArrayData;
use arrow_data::ArrayDataBuilder;
use borsh::BorshDeserialize;
use borsh::BorshSerialize;
use databend_common_base::base::OrderedFloat;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use enum_as_inner::EnumAsInner;
use itertools::Itertools;
use lexical_core::ToLexicalWithOptions;
use num_traits::NumCast;
use num_traits::float::FloatCore;
use serde::Deserialize;
use serde::Serialize;

use super::AccessType;
use super::ArgType;
use super::BuilderMut;
use super::DataType;
use super::SimpleType;
use super::SimpleValueType;
use super::ValueType;
use super::decimal::DecimalSize;
use crate::ColumnBuilder;
use crate::ScalarRef;
use crate::property::Domain;
use crate::utils::arrow::buffer_into_mut;
use crate::values::Column;
use crate::values::Scalar;

pub type F32 = OrderedFloat<f32>;
pub type F64 = OrderedFloat<f64>;
pub use databend_common_column::buffer::Buffer;

pub const ALL_UNSIGNED_INTEGER_TYPES: &[NumberDataType] = &[
    NumberDataType::UInt8,
    NumberDataType::UInt16,
    NumberDataType::UInt32,
    NumberDataType::UInt64,
];

pub const ALL_SIGNED_INTEGER_TYPES: &[NumberDataType] = &[
    NumberDataType::Int8,
    NumberDataType::Int16,
    NumberDataType::Int32,
    NumberDataType::Int64,
];

pub const ALL_INTEGER_TYPES: &[NumberDataType] = &[
    NumberDataType::UInt8,
    NumberDataType::UInt16,
    NumberDataType::UInt32,
    NumberDataType::UInt64,
    NumberDataType::Int8,
    NumberDataType::Int16,
    NumberDataType::Int32,
    NumberDataType::Int64,
];

pub const ALL_FLOAT_TYPES: &[NumberDataType] = &[NumberDataType::Float32, NumberDataType::Float64];
pub const ALL_NUMERICS_TYPES: &[NumberDataType] = &[
    NumberDataType::UInt8,
    NumberDataType::UInt16,
    NumberDataType::UInt32,
    NumberDataType::UInt64,
    NumberDataType::Int8,
    NumberDataType::Int16,
    NumberDataType::Int32,
    NumberDataType::Int64,
    NumberDataType::Float32,
    NumberDataType::Float64,
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreNumber<T: Number>(PhantomData<T>);

pub type Int8Type = NumberType<i8>;
pub type Int16Type = NumberType<i16>;
pub type Int32Type = NumberType<i32>;
pub type Int64Type = NumberType<i64>;
pub type UInt8Type = NumberType<u8>;
pub type UInt16Type = NumberType<u16>;
pub type UInt32Type = NumberType<u32>;
pub type UInt64Type = NumberType<u64>;
pub type Float32Type = NumberType<F32>;
pub type Float64Type = NumberType<F64>;

pub type NumberType<T> = SimpleValueType<CoreNumber<T>>;

impl<Num: Number> SimpleType for CoreNumber<Num> {
    type Scalar = Num;
    type Domain = SimpleDomain<Num>;

    fn downcast_scalar(scalar: &ScalarRef) -> Option<Self::Scalar> {
        Num::try_downcast_scalar(scalar.as_number()?)
    }

    fn downcast_column(col: &Column) -> Option<Buffer<Self::Scalar>> {
        Num::try_downcast_column(col.as_number()?).cloned()
    }

    #[inline]
    fn from_for_raw(raw: i128) -> Self::Scalar {
        // `raw as Num`. `Num` is one of the integer types below (floats are not frame of
        // reference encoded); the type tests are resolved at compile time and the conversion
        // from `$t` to `Num` is the identity, so a row costs a truncating cast, no range check.
        macro_rules! truncate {
            ($($t:ty),*) => {$(
                if std::any::TypeId::of::<Num>() == std::any::TypeId::of::<$t>() {
                    return num_traits::cast(raw as $t).unwrap();
                }
            )*};
        }
        truncate!(u8, u16, u32, u64, i8, i16, i32, i64);
        unreachable!(
            "{} is not frame of reference encodable",
            std::any::type_name::<Num>()
        )
    }

    fn downcast_domain(domain: &Domain) -> Option<Self::Domain> {
        Num::try_downcast_domain(domain.as_number()?)
    }

    fn downcast_builder(builder: &mut ColumnBuilder) -> Option<&mut Vec<Self::Scalar>> {
        match builder {
            ColumnBuilder::Number(num) => Num::try_downcast_builder(num),
            _ => None,
        }
    }

    fn downcast_owned_builder(builder: ColumnBuilder) -> Option<Vec<Self::Scalar>> {
        match builder {
            ColumnBuilder::Number(num) => Num::try_downcast_owned_builder(num),
            _ => None,
        }
    }

    fn upcast_column_builder(
        builder: Vec<Self::Scalar>,
        data_type: &DataType,
    ) -> Option<ColumnBuilder> {
        debug_assert!(data_type.is_number());
        Num::try_upcast_column_builder(builder)
    }

    fn upcast_scalar(scalar: Self::Scalar, data_type: &DataType) -> Scalar {
        debug_assert!(data_type.is_number());
        Scalar::Number(Num::upcast_scalar(scalar))
    }

    fn upcast_domain(domain: Self::Domain, data_type: &DataType) -> Domain {
        debug_assert!(data_type.is_number());
        Domain::Number(Num::upcast_domain(domain))
    }

    fn upcast_column(col: Buffer<Self::Scalar>, data_type: &DataType) -> Column {
        debug_assert!(data_type.is_number());
        Column::Number(Num::upcast_column(col))
    }

    fn compare(lhs: &Self::Scalar, rhs: &Self::Scalar) -> Ordering {
        lhs.cmp(rhs)
    }

    #[inline(always)]
    fn greater_than(left: &Self::Scalar, right: &Self::Scalar) -> bool {
        left > right
    }

    #[inline(always)]
    fn less_than(left: &Self::Scalar, right: &Self::Scalar) -> bool {
        left < right
    }

    #[inline(always)]
    fn greater_than_equal(left: &Self::Scalar, right: &Self::Scalar) -> bool {
        left >= right
    }

    #[inline(always)]
    fn less_than_equal(left: &Self::Scalar, right: &Self::Scalar) -> bool {
        left <= right
    }
}

impl<Num: Number> ArgType for NumberType<Num> {
    fn data_type() -> DataType {
        DataType::Number(Num::data_type())
    }

    fn full_domain() -> Self::Domain {
        SimpleDomain {
            min: Num::MIN,
            max: Num::MAX,
        }
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    BorshSerialize,
    BorshDeserialize,
    EnumAsInner,
)]
pub enum NumberDataType {
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
}

#[derive(
    Clone,
    Copy,
    PartialEq,
    Eq,
    EnumAsInner,
    Serialize,
    Deserialize,
    BorshSerialize,
    BorshDeserialize,
)]
pub enum NumberScalar {
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(F32),
    Float64(F64),
}

#[derive(Clone, PartialEq, EnumAsInner)]
pub enum NumberColumn {
    UInt8(Buffer<u8>),
    UInt16(Buffer<u16>),
    UInt32(Buffer<u32>),
    UInt64(Buffer<u64>),
    Int8(Buffer<i8>),
    Int16(Buffer<i16>),
    Int32(Buffer<i32>),
    Int64(Buffer<i64>),
    Float32(Buffer<F32>),
    Float64(Buffer<F64>),
}

#[derive(Clone, PartialEq, EnumAsInner, Debug)]
pub enum NumberColumnVec {
    UInt8(Vec<Buffer<u8>>),
    UInt16(Vec<Buffer<u16>>),
    UInt32(Vec<Buffer<u32>>),
    UInt64(Vec<Buffer<u64>>),
    Int8(Vec<Buffer<i8>>),
    Int16(Vec<Buffer<i16>>),
    Int32(Vec<Buffer<i32>>),
    Int64(Vec<Buffer<i64>>),
    Float32(Vec<Buffer<F32>>),
    Float64(Vec<Buffer<F64>>),
}

#[derive(Debug, Clone, PartialEq, Eq, EnumAsInner)]
pub enum NumberColumnBuilder {
    UInt8(Vec<u8>),
    UInt16(Vec<u16>),
    UInt32(Vec<u32>),
    UInt64(Vec<u64>),
    Int8(Vec<i8>),
    Int16(Vec<i16>),
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    Float32(Vec<F32>),
    Float64(Vec<F64>),
}

#[derive(Debug, Clone, PartialEq, Eq, EnumAsInner)]
pub enum NumberDomain {
    UInt8(SimpleDomain<u8>),
    UInt16(SimpleDomain<u16>),
    UInt32(SimpleDomain<u32>),
    UInt64(SimpleDomain<u64>),
    Int8(SimpleDomain<i8>),
    Int16(SimpleDomain<i16>),
    Int32(SimpleDomain<i32>),
    Int64(SimpleDomain<i64>),
    Float32(SimpleDomain<F32>),
    Float64(SimpleDomain<F64>),
}

/// A runtime-erased number type backed by [`NumberScalar`] and [`NumberColumn`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnyNumberType;

pub struct NumberColumnIterator<'a> {
    column: &'a NumberColumn,
    index: usize,
}

impl Iterator for NumberColumnIterator<'_> {
    type Item = NumberScalar;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.column.index(self.index)?;
        self.index += 1;
        Some(item)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.column.len() - self.index;
        (remaining, Some(remaining))
    }
}

impl ExactSizeIterator for NumberColumnIterator<'_> {}

unsafe impl TrustedLen for NumberColumnIterator<'_> {}

impl AccessType for AnyNumberType {
    type Scalar = NumberScalar;
    type ScalarRef<'a> = NumberScalar;
    type Column = NumberColumn;
    type Domain = NumberDomain;
    type ColumnIterator<'a> = NumberColumnIterator<'a>;

    fn to_owned_scalar(scalar: Self::ScalarRef<'_>) -> Self::Scalar {
        scalar
    }

    fn to_scalar_ref(scalar: &Self::Scalar) -> Self::ScalarRef<'_> {
        *scalar
    }

    fn try_downcast_scalar<'a>(scalar: &ScalarRef<'a>) -> Result<Self::ScalarRef<'a>> {
        scalar.as_number().copied().ok_or_else(|| {
            ErrorCode::BadDataValueType(format!("failed to downcast scalar {scalar:?} into number"))
        })
    }

    fn try_downcast_column(col: &Column) -> Result<Self::Column> {
        if let Column::Encoded(encoded) = col {
            return Self::try_downcast_column(&encoded.decode());
        }
        col.as_number().cloned().ok_or_else(|| {
            ErrorCode::BadDataValueType(format!("failed to downcast column {col:?} into number"))
        })
    }

    fn try_downcast_domain(domain: &Domain) -> Result<Self::Domain> {
        domain.as_number().cloned().ok_or_else(|| {
            ErrorCode::BadDataValueType(format!("failed to downcast domain {domain:?} into number"))
        })
    }

    fn column_len(col: &Self::Column) -> usize {
        col.len()
    }

    fn index_column(col: &Self::Column, index: usize) -> Option<Self::ScalarRef<'_>> {
        col.index(index)
    }

    unsafe fn index_column_unchecked(col: &Self::Column, index: usize) -> Self::ScalarRef<'_> {
        unsafe { col.index_unchecked(index) }
    }

    fn slice_column(col: &Self::Column, range: Range<usize>) -> Self::Column {
        col.slice(range)
    }

    fn iter_column(col: &Self::Column) -> Self::ColumnIterator<'_> {
        NumberColumnIterator {
            column: col,
            index: 0,
        }
    }

    fn column_memory_size(col: &Self::Column, _gc: bool) -> usize {
        crate::with_number_mapped_type!(|NUM| match col {
            NumberColumn::NUM(values) => values.len() * std::mem::size_of::<NUM>(),
        })
    }

    fn compare(lhs: Self::ScalarRef<'_>, rhs: Self::ScalarRef<'_>) -> Ordering {
        lhs.partial_cmp(&rhs)
            .expect("number columns must contain a single number type")
    }
}

impl ValueType for AnyNumberType {
    type ColumnBuilder = NumberColumnBuilder;
    type ColumnBuilderMut<'a> = BuilderMut<'a, Self>;

    fn upcast_scalar_with_type(scalar: Self::Scalar, data_type: &DataType) -> Scalar {
        debug_assert_eq!(DataType::Number(scalar.data_type()), *data_type);
        Scalar::Number(scalar)
    }

    fn upcast_domain_with_type(domain: Self::Domain, data_type: &DataType) -> Domain {
        debug_assert!(matches!(data_type, DataType::Number(_)));
        Domain::Number(domain)
    }

    fn upcast_column_with_type(col: Self::Column, data_type: &DataType) -> Column {
        debug_assert_eq!(DataType::Number(col.data_type()), *data_type);
        Column::Number(col)
    }

    fn downcast_builder(builder: &mut ColumnBuilder) -> Self::ColumnBuilderMut<'_> {
        match builder {
            ColumnBuilder::Number(builder) => builder.into(),
            _ => unreachable!("expected number column builder"),
        }
    }

    fn try_upcast_column_builder(
        builder: Self::ColumnBuilder,
        data_type: &DataType,
    ) -> Option<ColumnBuilder> {
        (DataType::Number(builder.data_type()) == *data_type)
            .then(|| ColumnBuilder::Number(builder))
    }

    fn column_to_builder(col: Self::Column) -> Self::ColumnBuilder {
        NumberColumnBuilder::from_column(col)
    }

    fn builder_len(builder: &Self::ColumnBuilder) -> usize {
        builder.len()
    }

    fn builder_len_mut(builder: &Self::ColumnBuilderMut<'_>) -> usize {
        builder.len()
    }

    fn push_item_mut(builder: &mut Self::ColumnBuilderMut<'_>, item: Self::ScalarRef<'_>) {
        builder.push(item);
    }

    fn push_item_repeat_mut(
        builder: &mut Self::ColumnBuilderMut<'_>,
        item: Self::ScalarRef<'_>,
        n: usize,
    ) {
        builder.push_repeat(item, n);
    }

    fn push_default_mut(builder: &mut Self::ColumnBuilderMut<'_>) {
        builder.push_default();
    }

    fn append_column_mut(builder: &mut Self::ColumnBuilderMut<'_>, other: &Self::Column) {
        builder.append_column(other);
    }

    fn build_column(builder: Self::ColumnBuilder) -> Self::Column {
        builder.build()
    }

    fn build_scalar(builder: Self::ColumnBuilder) -> Self::Scalar {
        builder.build_scalar()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimpleDomain<T> {
    pub min: T,
    pub max: T,
}

impl<T> SimpleDomain<T>
where T: PartialOrd + Debug
{
    pub fn check_valid(&self) -> Result<()> {
        if self.min <= self.max {
            Ok(())
        } else {
            Err(ErrorCode::Internal(format!(
                "invalid simple domain: {:?}",
                self
            )))
        }
    }
}

impl NumberDomain {
    pub fn check_valid(&self) -> Result<()> {
        match self {
            NumberDomain::UInt8(domain) => domain.check_valid(),
            NumberDomain::UInt16(domain) => domain.check_valid(),
            NumberDomain::UInt32(domain) => domain.check_valid(),
            NumberDomain::UInt64(domain) => domain.check_valid(),
            NumberDomain::Int8(domain) => domain.check_valid(),
            NumberDomain::Int16(domain) => domain.check_valid(),
            NumberDomain::Int32(domain) => domain.check_valid(),
            NumberDomain::Int64(domain) => domain.check_valid(),
            NumberDomain::Float32(domain) => domain.check_valid(),
            NumberDomain::Float64(domain) => domain.check_valid(),
        }
    }

    pub fn finite_cardinality_upper(&self) -> Option<u128> {
        if let Err(error) = self.check_valid() {
            debug_assert!(false, "invalid number domain: {error}");
            return None;
        }

        match self {
            NumberDomain::UInt8(domain) => Some(domain.max as u128 - domain.min as u128 + 1),
            NumberDomain::UInt16(domain) => Some(domain.max as u128 - domain.min as u128 + 1),
            NumberDomain::UInt32(domain) => Some(domain.max as u128 - domain.min as u128 + 1),
            NumberDomain::UInt64(domain) => Some(domain.max as u128 - domain.min as u128 + 1),
            NumberDomain::Int8(domain) => Some(domain.max.abs_diff(domain.min) as u128 + 1),
            NumberDomain::Int16(domain) => Some(domain.max.abs_diff(domain.min) as u128 + 1),
            NumberDomain::Int32(domain) => Some(domain.max.abs_diff(domain.min) as u128 + 1),
            NumberDomain::Int64(domain) => Some(domain.max.abs_diff(domain.min) as u128 + 1),
            NumberDomain::Float32(_) | NumberDomain::Float64(_) => None,
        }
    }
}

impl NumberDataType {
    pub const fn new(bit_width: u8, is_signed: bool, is_float: bool) -> Self {
        match (bit_width, is_signed, is_float) {
            (8, false, false) => NumberDataType::UInt8,
            (16, false, false) => NumberDataType::UInt16,
            (32, false, false) => NumberDataType::UInt32,
            (64, false, false) => NumberDataType::UInt64,
            (8, true, false) => NumberDataType::Int8,
            (16, true, false) => NumberDataType::Int16,
            (32, true, false) => NumberDataType::Int32,
            (64, true, false) => NumberDataType::Int64,
            (32, true, true) => NumberDataType::Float32,
            (64, true, true) => NumberDataType::Float64,
            _ => panic!("unsupported numeric type"),
        }
    }

    pub const fn bit_width(&self) -> u8 {
        match self {
            NumberDataType::UInt8 => 8,
            NumberDataType::UInt16 => 16,
            NumberDataType::UInt32 => 32,
            NumberDataType::UInt64 => 64,
            NumberDataType::Int8 => 8,
            NumberDataType::Int16 => 16,
            NumberDataType::Int32 => 32,
            NumberDataType::Int64 => 64,
            NumberDataType::Float32 => 32,
            NumberDataType::Float64 => 64,
        }
    }

    pub const fn is_signed(&self) -> bool {
        match self {
            NumberDataType::UInt8 => false,
            NumberDataType::UInt16 => false,
            NumberDataType::UInt32 => false,
            NumberDataType::UInt64 => false,
            NumberDataType::Int8 => true,
            NumberDataType::Int16 => true,
            NumberDataType::Int32 => true,
            NumberDataType::Int64 => true,
            NumberDataType::Float32 => true,
            NumberDataType::Float64 => true,
        }
    }

    pub const fn is_float(&self) -> bool {
        match self {
            NumberDataType::UInt8 => false,
            NumberDataType::UInt16 => false,
            NumberDataType::UInt32 => false,
            NumberDataType::UInt64 => false,
            NumberDataType::Int8 => false,
            NumberDataType::Int16 => false,
            NumberDataType::Int32 => false,
            NumberDataType::Int64 => false,
            NumberDataType::Float32 => true,
            NumberDataType::Float64 => true,
        }
    }

    pub const fn is_integer(&self) -> bool {
        !self.is_float()
    }

    pub const fn can_lossless_cast_to(self, dest: Self) -> bool {
        match (self.is_float(), dest.is_float()) {
            (true, true) => self.bit_width() <= dest.bit_width(),
            (true, false) => false,
            (false, true) => self.bit_width() < dest.bit_width(),
            (false, false) => match (self.is_signed(), dest.is_signed()) {
                (true, true) | (false, false) => self.bit_width() <= dest.bit_width(),
                (false, true) => {
                    if let Some(self_next_bit_width) = next_bit_width(self.bit_width()) {
                        self_next_bit_width <= dest.bit_width()
                    } else {
                        false
                    }
                }
                (true, false) => false,
            },
        }
    }

    pub const fn need_round_cast_to(self, dest: Self) -> bool {
        match (self.is_float(), dest.is_float()) {
            (true, false) => true,
            (_, _) => false,
        }
    }

    pub fn get_decimal_properties(&self) -> Option<DecimalSize> {
        let (precision, scale) = match self {
            NumberDataType::Int8 => (3, 0),
            NumberDataType::Int16 => (5, 0),
            NumberDataType::Int32 => (10, 0),
            NumberDataType::Int64 => (19, 0),
            NumberDataType::UInt8 => (3, 0),
            NumberDataType::UInt16 => (5, 0),
            NumberDataType::UInt32 => (10, 0),
            NumberDataType::UInt64 => (20, 0),
            _ => return None,
        };
        Some(DecimalSize::new_unchecked(precision, scale))
    }
}

const fn next_bit_width(width: u8) -> Option<u8> {
    match width {
        8 => Some(16),
        16 => Some(32),
        32 => Some(64),
        64 => None,
        _ => panic!("invalid bit width"),
    }
}

impl PartialOrd for NumberScalar {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        crate::with_number_type!(|NUM_TYPE| match (self, other) {
            (NumberScalar::NUM_TYPE(lhs), NumberScalar::NUM_TYPE(rhs)) => lhs.partial_cmp(rhs),
            _ => None,
        })
    }
}

impl PartialOrd for NumberColumn {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        crate::with_number_type!(|NUM_TYPE| match (self, other) {
            (NumberColumn::NUM_TYPE(lhs), NumberColumn::NUM_TYPE(rhs)) =>
                lhs.iter().partial_cmp(rhs.iter()),
            _ => None,
        })
    }
}

impl NumberScalar {
    pub fn domain(&self) -> NumberDomain {
        crate::with_number_type!(|NUM_TYPE| match self {
            NumberScalar::NUM_TYPE(num) => NumberDomain::NUM_TYPE(SimpleDomain {
                min: *num,
                max: *num,
            }),
        })
    }

    pub fn is_positive(&self) -> bool {
        crate::with_integer_mapped_type!(|NUM_TYPE| match self {
            NumberScalar::NUM_TYPE(num) => *num > 0,
            NumberScalar::Float32(num) => num.is_sign_positive(),
            NumberScalar::Float64(num) => num.is_sign_positive(),
        })
    }

    pub fn data_type(&self) -> NumberDataType {
        crate::with_number_type!(|NUM_TYPE| match self {
            NumberScalar::NUM_TYPE(_) => NumberDataType::NUM_TYPE,
        })
    }

    pub fn is_integer(&self) -> bool {
        crate::with_integer_mapped_type!(|NUM_TYPE| match self {
            NumberScalar::NUM_TYPE(_) => true,
            _ => false,
        })
    }

    pub fn integer_to_i128(&self) -> Option<i128> {
        crate::with_integer_mapped_type!(|NUM_TYPE| match self {
            NumberScalar::NUM_TYPE(x) => Some(*x as i128),
            _ => None,
        })
    }

    pub fn float_to_f64(&self) -> Option<f64> {
        match self {
            NumberScalar::Float32(value) => Some(value.into_inner() as f64),
            NumberScalar::Float64(value) => Some(value.into_inner()),
            _ => None,
        }
    }

    pub fn to_f32(&self) -> F32 {
        crate::with_integer_mapped_type!(|NUM_TYPE| match self {
            NumberScalar::NUM_TYPE(num) => (*num as f32).into(),
            NumberScalar::Float32(num) => *num,
            NumberScalar::Float64(num) => (num.into_inner() as f32).into(),
        })
    }

    pub fn to_f64(&self) -> F64 {
        crate::with_integer_mapped_type!(|NUM_TYPE| match self {
            NumberScalar::NUM_TYPE(num) => (*num as f64).into(),
            NumberScalar::Float32(num) => (num.into_inner() as f64).into(),
            NumberScalar::Float64(num) => *num,
        })
    }
}

impl<T> From<T> for NumberScalar
where T: Number
{
    fn from(value: T) -> Self {
        T::upcast_scalar(value)
    }
}

/// Orders `-0.0` before `+0.0` while preserving `OrderedFloat`'s `NaN` ordering so float domains
/// distinguish mixed `[-0.0, +0.0]` ranges from pure `[-0.0]` or `[+0.0]` singletons.
#[inline]
pub fn float_domain_min<T: num_traits::float::FloatCore>(
    a: OrderedFloat<T>,
    b: OrderedFloat<T>,
) -> OrderedFloat<T> {
    match a.cmp(&b) {
        std::cmp::Ordering::Less => a,
        std::cmp::Ordering::Greater => b,
        std::cmp::Ordering::Equal => {
            if a.is_sign_negative() {
                a
            } else {
                b
            }
        }
    }
}

#[inline]
pub fn float_domain_max<T: num_traits::float::FloatCore>(
    a: OrderedFloat<T>,
    b: OrderedFloat<T>,
) -> OrderedFloat<T> {
    match a.cmp(&b) {
        std::cmp::Ordering::Greater => a,
        std::cmp::Ordering::Less => b,
        std::cmp::Ordering::Equal => {
            if a.is_sign_positive() {
                a
            } else {
                b
            }
        }
    }
}

impl NumberColumn {
    pub fn len(&self) -> usize {
        crate::with_number_type!(|NUM_TYPE| match self {
            NumberColumn::NUM_TYPE(col) => col.len(),
        })
    }

    pub fn index(&self, index: usize) -> Option<NumberScalar> {
        crate::with_number_type!(|NUM_TYPE| match self {
            NumberColumn::NUM_TYPE(col) => Some(NumberScalar::NUM_TYPE(col.get(index).cloned()?)),
        })
    }

    /// # Safety
    ///
    /// Calling this method with an out-of-bounds index is *[undefined behavior]*
    pub unsafe fn index_unchecked(&self, index: usize) -> NumberScalar {
        debug_assert!(index < self.len());

        crate::with_number_type!(|NUM_TYPE| match self {
            NumberColumn::NUM_TYPE(col) => NumberScalar::NUM_TYPE(*col.get_unchecked(index)),
        })
    }

    pub fn slice(&self, range: Range<usize>) -> Self {
        assert!(
            range.end <= self.len(),
            "range {:?} out of len {}",
            range,
            self.len()
        );

        crate::with_number_type!(|NUM_TYPE| match self {
            NumberColumn::NUM_TYPE(col) => {
                NumberColumn::NUM_TYPE(col.clone().sliced(range.start, range.end - range.start))
            }
        })
    }

    pub fn domain(&self) -> NumberDomain {
        assert!(self.len() > 0);
        match self {
            NumberColumn::Float32(col) => {
                let mut min = col[0];
                let mut max = col[0];
                for &v in &col[1..] {
                    min = float_domain_min(min, v);
                    max = float_domain_max(max, v);
                }
                NumberDomain::Float32(SimpleDomain { min, max })
            }
            NumberColumn::Float64(col) => {
                let mut min = col[0];
                let mut max = col[0];
                for &v in &col[1..] {
                    min = float_domain_min(min, v);
                    max = float_domain_max(max, v);
                }
                NumberDomain::Float64(SimpleDomain { min, max })
            }
            _ => crate::with_number_type!(|NUM_TYPE| match self {
                NumberColumn::NUM_TYPE(col) => {
                    let (min, max) = col.iter().minmax().into_option().unwrap();
                    NumberDomain::NUM_TYPE(SimpleDomain {
                        min: *min,
                        max: *max,
                    })
                }
            }),
        }
    }

    pub fn arrow_buffer(&self) -> arrow_buffer::Buffer {
        match self {
            NumberColumn::UInt8(buffer) => buffer.clone().into(),
            NumberColumn::UInt16(buffer) => buffer.clone().into(),
            NumberColumn::UInt32(buffer) => buffer.clone().into(),
            NumberColumn::UInt64(buffer) => buffer.clone().into(),
            NumberColumn::Int8(buffer) => buffer.clone().into(),
            NumberColumn::Int16(buffer) => buffer.clone().into(),
            NumberColumn::Int32(buffer) => buffer.clone().into(),
            NumberColumn::Int64(buffer) => buffer.clone().into(),
            NumberColumn::Float32(buffer) => {
                let r = unsafe { std::mem::transmute::<Buffer<F32>, Buffer<f32>>(buffer.clone()) };
                r.into()
            }
            NumberColumn::Float64(buffer) => {
                let r = unsafe { std::mem::transmute::<Buffer<F64>, Buffer<f64>>(buffer.clone()) };
                r.into()
            }
        }
    }

    pub fn arrow_data(&self, arrow_type: arrow_schema::DataType) -> ArrayData {
        let buffer = self.arrow_buffer();
        let builder = ArrayDataBuilder::new(arrow_type)
            .len(self.len())
            .buffers(vec![buffer]);
        unsafe { builder.build_unchecked() }
    }

    pub fn try_from_arrow_data(array: ArrayData) -> Result<Self> {
        let Some(buffer) = array.buffers().first().cloned() else {
            return Err(ErrorCode::Unimplemented(format!(
                "Unsupported data type: {:?} into number column",
                array.data_type()
            )));
        };
        match array.data_type() {
            arrow_schema::DataType::UInt8 => Ok(NumberColumn::UInt8(buffer.into())),
            arrow_schema::DataType::UInt16 => Ok(NumberColumn::UInt16(buffer.into())),
            arrow_schema::DataType::UInt32 => Ok(NumberColumn::UInt32(buffer.into())),
            arrow_schema::DataType::UInt64 => Ok(NumberColumn::UInt64(buffer.into())),
            arrow_schema::DataType::Int8 => Ok(NumberColumn::Int8(buffer.into())),
            arrow_schema::DataType::Int16 => Ok(NumberColumn::Int16(buffer.into())),
            arrow_schema::DataType::Int32 => Ok(NumberColumn::Int32(buffer.into())),
            arrow_schema::DataType::Int64 => Ok(NumberColumn::Int64(buffer.into())),
            arrow_schema::DataType::Timestamp(_, _) => Ok(NumberColumn::Int64(buffer.into())),
            arrow_schema::DataType::Date32 => Ok(NumberColumn::Int32(buffer.into())),
            arrow_schema::DataType::Date64 => Ok(NumberColumn::Int64(buffer.into())),
            arrow_schema::DataType::Float32 => {
                let buffer = buffer.into();
                let buffer = unsafe { std::mem::transmute::<Buffer<f32>, Buffer<F32>>(buffer) };
                Ok(NumberColumn::Float32(buffer))
            }
            arrow_schema::DataType::Float64 => {
                let buffer = buffer.into();
                let buffer = unsafe { std::mem::transmute::<Buffer<f64>, Buffer<F64>>(buffer) };
                Ok(NumberColumn::Float64(buffer))
            }
            data_type => Err(ErrorCode::Unimplemented(format!(
                "Unsupported data type: {:?} into number column",
                data_type
            ))),
        }
    }

    pub fn data_type(&self) -> NumberDataType {
        crate::with_number_type!(|NUM_TYPE| match self {
            NumberColumn::NUM_TYPE(_) => NumberDataType::NUM_TYPE,
        })
    }
}

impl NumberColumnBuilder {
    pub fn from_column(col: NumberColumn) -> Self {
        crate::with_number_type!(|NUM_TYPE| match col {
            NumberColumn::NUM_TYPE(col) => NumberColumnBuilder::NUM_TYPE(buffer_into_mut(col)),
        })
    }

    pub fn repeat(scalar: NumberScalar, n: usize) -> NumberColumnBuilder {
        crate::with_number_type!(|NUM_TYPE| match scalar {
            NumberScalar::NUM_TYPE(num) => NumberColumnBuilder::NUM_TYPE(vec![num; n]),
        })
    }

    pub fn len(&self) -> usize {
        crate::with_number_type!(|NUM_TYPE| match self {
            NumberColumnBuilder::NUM_TYPE(col) => col.len(),
        })
    }

    pub fn with_capacity(ty: &NumberDataType, capacity: usize) -> Self {
        crate::with_number_type!(|NUM_TYPE| match ty {
            NumberDataType::NUM_TYPE => NumberColumnBuilder::NUM_TYPE(Vec::with_capacity(capacity)),
        })
    }

    pub fn repeat_default(ty: &NumberDataType, len: usize) -> Self {
        crate::with_number_mapped_type!(|NUM_TYPE| match ty {
            NumberDataType::NUM_TYPE => {
                let s = NumberScalar::from(NUM_TYPE::default());
                Self::repeat(s, len)
            }
        })
    }

    pub fn push(&mut self, item: NumberScalar) {
        self.push_repeat(item, 1)
    }

    pub fn push_repeat(&mut self, item: NumberScalar, n: usize) {
        crate::with_number_type!(|NUM_TYPE| match (self, item) {
            (NumberColumnBuilder::NUM_TYPE(builder), NumberScalar::NUM_TYPE(value)) => {
                if n == 1 {
                    builder.push(value)
                } else {
                    builder.resize(builder.len() + n, value)
                }
            }
            (builder, scalar) => unreachable!("unable to push {scalar:?} to {builder:?}"),
        })
    }

    pub fn push_default(&mut self) {
        crate::with_number_mapped_type!(|NUM_TYPE| match self {
            NumberColumnBuilder::NUM_TYPE(builder) => builder.push(NUM_TYPE::default()),
        })
    }

    pub fn append_column(&mut self, other: &NumberColumn) {
        crate::with_number_type!(|NUM_TYPE| match (self, other) {
            (NumberColumnBuilder::NUM_TYPE(builder), NumberColumn::NUM_TYPE(other)) => {
                builder.extend_from_slice(other);
            }
            (this, other) => unreachable!(
                "unable append column(data type: {:?}) into builder(data type: {:?})",
                other.data_type(),
                this.data_type()
            ),
        })
    }

    pub fn build(self) -> NumberColumn {
        crate::with_number_type!(|NUM_TYPE| match self {
            NumberColumnBuilder::NUM_TYPE(builder) => NumberColumn::NUM_TYPE(builder.into()),
        })
    }

    pub fn build_scalar(self) -> NumberScalar {
        assert_eq!(self.len(), 1);

        crate::with_number_type!(|NUM_TYPE| match self {
            NumberColumnBuilder::NUM_TYPE(builder) => NumberScalar::NUM_TYPE(builder[0]),
        })
    }

    pub fn pop(&mut self) -> Option<NumberScalar> {
        crate::with_number_type!(|NUM_TYPE| match self {
            NumberColumnBuilder::NUM_TYPE(builder) => builder.pop().map(NumberScalar::NUM_TYPE),
        })
    }

    pub fn data_type(&self) -> NumberDataType {
        crate::with_number_type!(|NUM_TYPE| match self {
            NumberColumnBuilder::NUM_TYPE(_) => NumberDataType::NUM_TYPE,
        })
    }
}

impl<T: Number> SimpleDomain<T> {
    /// Returns the saturating cast domain and a flag denoting whether overflow happened.
    pub fn overflow_cast<U: Number>(&self) -> (SimpleDomain<U>, bool) {
        self.overflow_cast_with_minmax(U::MIN, U::MAX)
    }

    pub fn overflow_cast_with_minmax<U: Number>(&self, min: U, max: U) -> (SimpleDomain<U>, bool) {
        let (min, min_overflowing) =
            overflow_cast_with_minmax::<T, U>(self.min, min, max).unwrap_or((min, true));
        let (max, max_overflowing) =
            overflow_cast_with_minmax::<T, U>(self.max, min, max).unwrap_or((max, true));

        (
            SimpleDomain { min, max },
            min_overflowing || max_overflowing,
        )
    }
}

fn overflow_cast_with_minmax<T: Number, U: Number>(src: T, min: U, max: U) -> Option<(U, bool)> {
    let dest_min: T = num_traits::cast(min).unwrap_or(T::MIN);
    let dest_max: T = num_traits::cast(max).unwrap_or(T::MAX);
    let src_clamp: T = src.clamp(dest_min, dest_max);
    let overflowing = src != src_clamp;

    // It will have errors if the src type is Inf/NaN
    let dest: U = num_traits::cast(src_clamp)?;
    Some((dest, overflowing))
}

#[macro_export]
macro_rules! with_number_type {
    ( | $t:tt | $($tail:tt)* ) => {
        match_template::match_template! {
            $t = [UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64, Float32, Float64],
            $($tail)*
        }
    }
}

#[macro_export]
macro_rules! with_unsigned_integer_mapped_type {
    (| $t:tt | $($tail:tt)*) => {
        match_template::match_template! {
            $t = [
                UInt8 => u8, UInt16 => u16, UInt32 => u32, UInt64 => u64
            ],
            $($tail)*
        }
    }
}

#[macro_export]
macro_rules! with_signed_integer_mapped_type {
    (| $t:tt | $($tail:tt)*) => {
        match_template::match_template! {
            $t = [
                Int8 => i8, Int16 => i16, Int32 => i32, Int64 => i64,
            ],
            $($tail)*
        }
    }
}

#[macro_export]
macro_rules! with_integer_mapped_type {
    (| $t:tt | $($tail:tt)*) => {
        match_template::match_template! {
            $t = [
                UInt8 => u8, UInt16 => u16, UInt32 => u32, UInt64 => u64,
                Int8 => i8, Int16 => i16, Int32 => i32, Int64 => i64,
            ],
            $($tail)*
        }
    }
}

#[macro_export]
macro_rules! with_float_mapped_type {
    (| $t:tt | $($tail:tt)*) => {
        match_template::match_template! {
            $t = [
                Float32 => $crate::types::number::F32, Float64 => $crate::types::number::F64
            ],
            $($tail)*
        }
    }
}

#[macro_export]
macro_rules! with_number_mapped_type {
    (| $t:tt | $($tail:tt)*) => {
        match_template::match_template! {
            $t = [
                UInt8 => u8, UInt16 => u16, UInt32 => u32, UInt64 => u64,
                Int8 => i8, Int16 => i16, Int32 => i32, Int64 => i64,
                Float32 => $crate::types::number::F32, Float64 => $crate::types::number::F64
            ],
            $($tail)*
        }
    }
}

#[macro_export]
macro_rules! with_number_mapped_type_without_64 {
    (| $t:tt | $($tail:tt)*) => {
        match_template::match_template! {
            $t = [
                UInt8 => u8, UInt16 => u16, UInt32 => u32,
                Int8 => i8, Int16 => i16, Int32 => i32,
                Float32 => $crate::types::number::F32, Float64 => $crate::types::number::F64
            ],
            $($tail)*
        }
    }
}

pub trait Number:
    Copy
    + Debug
    + NumCast
    + Default
    + Clone
    + Copy
    + PartialEq
    + Eq
    + PartialOrd
    + Ord
    + Sync
    + Send
    + 'static
{
    type Native: ToLexicalWithOptions;

    const MIN: Self;
    const MAX: Self;

    const FLOATING: bool;
    const NEGATIVE: bool;

    /// Map the value to the representative of its equality class before deriving
    /// an equality key or hash. Floats collapse `-0.0` to `+0.0` and every NaN
    /// payload to one NaN; other numbers are returned unchanged.
    #[inline]
    fn canonicalize(self) -> Self {
        self
    }

    fn data_type() -> NumberDataType;
    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self>;
    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>>;
    fn try_downcast_builder(col: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>>;

    fn try_downcast_owned_builder(col: NumberColumnBuilder) -> Option<Vec<Self>>;

    fn try_upcast_column_builder(builder: Vec<Self>) -> Option<ColumnBuilder>;
    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>>;
    fn upcast_scalar(scalar: Self) -> NumberScalar;
    fn upcast_column(col: Buffer<Self>) -> NumberColumn;
    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain;

    fn lexical_options() -> <Self::Native as ToLexicalWithOptions>::Options {
        <Self::Native as ToLexicalWithOptions>::Options::default()
    }
}

impl Number for u8 {
    type Native = Self;
    const MIN: Self = u8::MIN;
    const MAX: Self = u8::MAX;
    const FLOATING: bool = false;
    const NEGATIVE: bool = false;

    fn data_type() -> NumberDataType {
        NumberDataType::UInt8
    }

    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self> {
        scalar.as_u_int8().cloned()
    }

    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>> {
        col.as_u_int8()
    }

    fn try_downcast_builder(builder: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>> {
        builder.as_u_int8_mut()
    }

    fn try_downcast_owned_builder(builder: NumberColumnBuilder) -> Option<Vec<Self>> {
        match builder {
            NumberColumnBuilder::UInt8(b) => Some(b),
            _ => None,
        }
    }

    fn try_upcast_column_builder(v: Vec<Self>) -> Option<ColumnBuilder> {
        Some(ColumnBuilder::Number(NumberColumnBuilder::UInt8(v)))
    }

    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>> {
        domain.as_u_int8().cloned()
    }

    fn upcast_scalar(scalar: Self) -> NumberScalar {
        NumberScalar::UInt8(scalar)
    }

    fn upcast_column(col: Buffer<Self>) -> NumberColumn {
        NumberColumn::UInt8(col)
    }

    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain {
        NumberDomain::UInt8(domain)
    }
}

impl Number for u16 {
    type Native = Self;
    const MIN: Self = u16::MIN;
    const MAX: Self = u16::MAX;
    const FLOATING: bool = false;
    const NEGATIVE: bool = false;

    fn data_type() -> NumberDataType {
        NumberDataType::UInt16
    }

    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self> {
        scalar.as_u_int16().cloned()
    }

    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>> {
        col.as_u_int16()
    }

    fn try_downcast_builder(builder: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>> {
        builder.as_u_int16_mut()
    }

    fn try_downcast_owned_builder(builder: NumberColumnBuilder) -> Option<Vec<Self>> {
        match builder {
            NumberColumnBuilder::UInt16(b) => Some(b),
            _ => None,
        }
    }

    fn try_upcast_column_builder(v: Vec<Self>) -> Option<ColumnBuilder> {
        Some(ColumnBuilder::Number(NumberColumnBuilder::UInt16(v)))
    }

    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>> {
        domain.as_u_int16().cloned()
    }

    fn upcast_scalar(scalar: Self) -> NumberScalar {
        NumberScalar::UInt16(scalar)
    }

    fn upcast_column(col: Buffer<Self>) -> NumberColumn {
        NumberColumn::UInt16(col)
    }

    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain {
        NumberDomain::UInt16(domain)
    }
}

impl Number for u32 {
    type Native = Self;

    const MIN: Self = u32::MIN;
    const MAX: Self = u32::MAX;
    const FLOATING: bool = false;
    const NEGATIVE: bool = false;

    fn data_type() -> NumberDataType {
        NumberDataType::UInt32
    }

    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self> {
        scalar.as_u_int32().cloned()
    }

    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>> {
        col.as_u_int32()
    }

    fn try_downcast_builder(builder: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>> {
        builder.as_u_int32_mut()
    }

    fn try_downcast_owned_builder(builder: NumberColumnBuilder) -> Option<Vec<Self>> {
        match builder {
            NumberColumnBuilder::UInt32(b) => Some(b),
            _ => None,
        }
    }

    fn try_upcast_column_builder(v: Vec<Self>) -> Option<ColumnBuilder> {
        Some(ColumnBuilder::Number(NumberColumnBuilder::UInt32(v)))
    }

    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>> {
        domain.as_u_int32().cloned()
    }

    fn upcast_scalar(scalar: Self) -> NumberScalar {
        NumberScalar::UInt32(scalar)
    }

    fn upcast_column(col: Buffer<Self>) -> NumberColumn {
        NumberColumn::UInt32(col)
    }

    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain {
        NumberDomain::UInt32(domain)
    }
}

impl Number for u64 {
    type Native = Self;

    const MIN: Self = u64::MIN;
    const MAX: Self = u64::MAX;
    const FLOATING: bool = false;
    const NEGATIVE: bool = false;

    fn data_type() -> NumberDataType {
        NumberDataType::UInt64
    }

    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self> {
        scalar.as_u_int64().cloned()
    }

    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>> {
        col.as_u_int64()
    }

    fn try_downcast_builder(builder: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>> {
        builder.as_u_int64_mut()
    }

    fn try_downcast_owned_builder(builder: NumberColumnBuilder) -> Option<Vec<Self>> {
        match builder {
            NumberColumnBuilder::UInt64(b) => Some(b),
            _ => None,
        }
    }

    fn try_upcast_column_builder(v: Vec<Self>) -> Option<ColumnBuilder> {
        Some(ColumnBuilder::Number(NumberColumnBuilder::UInt64(v)))
    }

    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>> {
        domain.as_u_int64().cloned()
    }

    fn upcast_scalar(scalar: Self) -> NumberScalar {
        NumberScalar::UInt64(scalar)
    }

    fn upcast_column(col: Buffer<Self>) -> NumberColumn {
        NumberColumn::UInt64(col)
    }

    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain {
        NumberDomain::UInt64(domain)
    }
}

impl Number for i8 {
    type Native = Self;

    const MIN: Self = i8::MIN;
    const MAX: Self = i8::MAX;
    const FLOATING: bool = false;
    const NEGATIVE: bool = true;

    fn data_type() -> NumberDataType {
        NumberDataType::Int8
    }

    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self> {
        scalar.as_int8().cloned()
    }

    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>> {
        col.as_int8()
    }

    fn try_downcast_builder(builder: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>> {
        builder.as_int8_mut()
    }

    fn try_downcast_owned_builder(builder: NumberColumnBuilder) -> Option<Vec<Self>> {
        match builder {
            NumberColumnBuilder::Int8(b) => Some(b),
            _ => None,
        }
    }

    fn try_upcast_column_builder(v: Vec<Self>) -> Option<ColumnBuilder> {
        Some(ColumnBuilder::Number(NumberColumnBuilder::Int8(v)))
    }

    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>> {
        domain.as_int8().cloned()
    }

    fn upcast_scalar(scalar: Self) -> NumberScalar {
        NumberScalar::Int8(scalar)
    }

    fn upcast_column(col: Buffer<Self>) -> NumberColumn {
        NumberColumn::Int8(col)
    }

    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain {
        NumberDomain::Int8(domain)
    }
}

impl Number for i16 {
    type Native = Self;

    const MIN: Self = i16::MIN;
    const MAX: Self = i16::MAX;
    const FLOATING: bool = false;
    const NEGATIVE: bool = true;

    fn data_type() -> NumberDataType {
        NumberDataType::Int16
    }

    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self> {
        scalar.as_int16().cloned()
    }

    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>> {
        col.as_int16()
    }

    fn try_downcast_builder(builder: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>> {
        builder.as_int16_mut()
    }

    fn try_downcast_owned_builder(builder: NumberColumnBuilder) -> Option<Vec<Self>> {
        match builder {
            NumberColumnBuilder::Int16(b) => Some(b),
            _ => None,
        }
    }

    fn try_upcast_column_builder(v: Vec<Self>) -> Option<ColumnBuilder> {
        Some(ColumnBuilder::Number(NumberColumnBuilder::Int16(v)))
    }

    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>> {
        domain.as_int16().cloned()
    }

    fn upcast_scalar(scalar: Self) -> NumberScalar {
        NumberScalar::Int16(scalar)
    }

    fn upcast_column(col: Buffer<Self>) -> NumberColumn {
        NumberColumn::Int16(col)
    }

    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain {
        NumberDomain::Int16(domain)
    }
}

impl Number for i32 {
    type Native = Self;

    const MIN: Self = i32::MIN;
    const MAX: Self = i32::MAX;
    const FLOATING: bool = false;
    const NEGATIVE: bool = true;

    fn data_type() -> NumberDataType {
        NumberDataType::Int32
    }

    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self> {
        scalar.as_int32().cloned()
    }

    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>> {
        col.as_int32()
    }

    fn try_downcast_builder(builder: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>> {
        builder.as_int32_mut()
    }

    fn try_downcast_owned_builder(builder: NumberColumnBuilder) -> Option<Vec<Self>> {
        match builder {
            NumberColumnBuilder::Int32(b) => Some(b),
            _ => None,
        }
    }

    fn try_upcast_column_builder(v: Vec<Self>) -> Option<ColumnBuilder> {
        Some(ColumnBuilder::Number(NumberColumnBuilder::Int32(v)))
    }

    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>> {
        domain.as_int32().cloned()
    }

    fn upcast_scalar(scalar: Self) -> NumberScalar {
        NumberScalar::Int32(scalar)
    }

    fn upcast_column(col: Buffer<Self>) -> NumberColumn {
        NumberColumn::Int32(col)
    }

    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain {
        NumberDomain::Int32(domain)
    }
}

impl Number for i64 {
    type Native = Self;

    const MIN: Self = i64::MIN;
    const MAX: Self = i64::MAX;
    const FLOATING: bool = false;
    const NEGATIVE: bool = true;

    fn data_type() -> NumberDataType {
        NumberDataType::Int64
    }

    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self> {
        scalar.as_int64().cloned()
    }

    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>> {
        col.as_int64()
    }

    fn try_downcast_builder(builder: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>> {
        builder.as_int64_mut()
    }

    fn try_downcast_owned_builder(builder: NumberColumnBuilder) -> Option<Vec<Self>> {
        match builder {
            NumberColumnBuilder::Int64(b) => Some(b),
            _ => None,
        }
    }

    fn try_upcast_column_builder(v: Vec<Self>) -> Option<ColumnBuilder> {
        Some(ColumnBuilder::Number(NumberColumnBuilder::Int64(v)))
    }

    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>> {
        domain.as_int64().cloned()
    }

    fn upcast_scalar(scalar: Self) -> NumberScalar {
        NumberScalar::Int64(scalar)
    }

    fn upcast_column(col: Buffer<Self>) -> NumberColumn {
        NumberColumn::Int64(col)
    }

    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain {
        NumberDomain::Int64(domain)
    }
}

impl Number for F32 {
    type Native = f32;

    const MIN: Self = OrderedFloat(f32::NEG_INFINITY);
    const MAX: Self = OrderedFloat(f32::NAN);
    const FLOATING: bool = true;
    const NEGATIVE: bool = true;

    #[inline]
    fn canonicalize(self) -> Self {
        OrderedFloat::canonicalize(self)
    }

    fn data_type() -> NumberDataType {
        NumberDataType::Float32
    }

    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self> {
        scalar.as_float32().cloned()
    }

    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>> {
        col.as_float32()
    }

    fn try_downcast_builder(builder: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>> {
        builder.as_float32_mut()
    }

    fn try_downcast_owned_builder(builder: NumberColumnBuilder) -> Option<Vec<Self>> {
        match builder {
            NumberColumnBuilder::Float32(b) => Some(b),
            _ => None,
        }
    }

    fn try_upcast_column_builder(v: Vec<Self>) -> Option<ColumnBuilder> {
        Some(ColumnBuilder::Number(NumberColumnBuilder::Float32(v)))
    }

    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>> {
        domain.as_float32().cloned()
    }

    fn upcast_scalar(scalar: Self) -> NumberScalar {
        NumberScalar::Float32(scalar)
    }

    fn upcast_column(col: Buffer<Self>) -> NumberColumn {
        NumberColumn::Float32(col)
    }

    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain {
        NumberDomain::Float32(domain)
    }

    fn lexical_options() -> <Self::Native as ToLexicalWithOptions>::Options {
        lexical_core::WriteFloatOptions::builder()
            .trim_floats(true)
            .build_unchecked()
    }
}

impl Number for F64 {
    type Native = f64;

    const MIN: Self = OrderedFloat(f64::NEG_INFINITY);
    const MAX: Self = OrderedFloat(f64::NAN);
    const FLOATING: bool = true;
    const NEGATIVE: bool = true;

    #[inline]
    fn canonicalize(self) -> Self {
        OrderedFloat::canonicalize(self)
    }

    fn data_type() -> NumberDataType {
        NumberDataType::Float64
    }

    fn try_downcast_scalar(scalar: &NumberScalar) -> Option<Self> {
        scalar.as_float64().cloned()
    }

    fn try_downcast_column(col: &NumberColumn) -> Option<&Buffer<Self>> {
        col.as_float64()
    }

    fn try_downcast_builder(builder: &mut NumberColumnBuilder) -> Option<&mut Vec<Self>> {
        builder.as_float64_mut()
    }

    fn try_downcast_owned_builder(builder: NumberColumnBuilder) -> Option<Vec<Self>> {
        match builder {
            NumberColumnBuilder::Float64(b) => Some(b),
            _ => None,
        }
    }

    fn try_upcast_column_builder(v: Vec<Self>) -> Option<ColumnBuilder> {
        Some(ColumnBuilder::Number(NumberColumnBuilder::Float64(v)))
    }

    fn try_downcast_domain(domain: &NumberDomain) -> Option<SimpleDomain<Self>> {
        domain.as_float64().cloned()
    }

    fn upcast_scalar(scalar: Self) -> NumberScalar {
        NumberScalar::Float64(scalar)
    }

    fn upcast_column(col: Buffer<Self>) -> NumberColumn {
        NumberColumn::Float64(col)
    }

    fn upcast_domain(domain: SimpleDomain<Self>) -> NumberDomain {
        NumberDomain::Float64(domain)
    }

    fn lexical_options() -> <Self::Native as ToLexicalWithOptions>::Options {
        lexical_core::WriteFloatOptions::builder()
            .trim_floats(true)
            .build_unchecked()
    }
}
