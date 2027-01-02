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

#![allow(clippy::absurd_extreme_comparisons)]

use std::ops::BitAnd;
use std::ops::BitOr;
use std::ops::BitXor;
use std::str::FromStr;
use std::sync::Arc;

use databend_common_expression::Column;
use databend_common_expression::Domain;
use databend_common_expression::EvalContext;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarFunction;
use databend_common_expression::ScalarFunctionDomain;
use databend_common_expression::serialize::read_decimal_with_size;
use databend_common_expression::try_vectorize_with_builder_1_arg;
use databend_common_expression::types::ALL_INTEGER_TYPES;
use databend_common_expression::types::ALL_NUMBER_CLASSES;
use databend_common_expression::types::ALL_NUMERICS_TYPES;
use databend_common_expression::types::ALL_UNSIGNED_INTEGER_TYPES;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::DataType;
use databend_common_expression::types::F32;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::NumberClass;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberDomain;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::SimpleDomain;
use databend_common_expression::types::StringType;
use databend_common_expression::types::nullable::NullableColumn;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::types::number::Buffer;
use databend_common_expression::types::number::F64;
use databend_common_expression::types::number::Number;
use databend_common_expression::types::number::NumberType;
use databend_common_expression::types::string::StringColumnBuilder;
use databend_common_expression::utils::arithmetics_type::ResultTypeOfUnary;
use databend_common_expression::values::Value;
use databend_common_expression::vectorize_with_builder_1_arg;
use databend_common_expression::with_integer_mapped_type;
use databend_common_expression::with_number_mapped_type;
use databend_common_expression::with_number_mapped_type_without_64;
use databend_functions_scalar_decimal::register_decimal_to_float;
use databend_functions_scalar_decimal::register_decimal_to_int;
use databend_functions_scalar_decimal::register_decimal_to_string;
use lexical_core::FormattedSize;
use num_traits::AsPrimitive;

pub fn register(registry: &mut FunctionRegistry) {
    registry.register_aliases("plus", &["add"]);
    registry.register_aliases("minus", &["subtract", "neg", "negate"]);
    registry.register_aliases("div", &["intdiv"]);
    registry.register_aliases("modulo", &["mod"]);
    registry.register_aliases("pow", &["power"]);
    registry.register_aliases("to_float64", &["to_double"]);
    registry.register_aliases("try_to_float64", &["try_to_double"]);
    registry.register_aliases("bit_and", &["bitand"]);
    registry.register_aliases("bit_or", &["bitor"]);
    registry.register_aliases("bit_xor", &["bitxor"]);
    registry.register_aliases("bit_not", &["bitnot"]);
    registry.register_aliases("bit_shift_left", &["bitshiftleft"]);
    registry.register_aliases("bit_shift_right", &["bitshiftright"]);

    register_unary_minus(registry);
    registry.register_rounding_dependent(register_string_to_number);
    register_number_to_string(registry);
    register_number_to_number(registry);
}

const BITWISE_CHUNK_LEN: usize = 1024;

#[inline]
fn as_i64_bits(col: &Column) -> Option<&[i64]> {
    let Column::Number(num) = col else {
        return None;
    };
    match num {
        NumberColumn::Int64(b) => Some(b.as_slice()),
        NumberColumn::UInt64(b) => {
            let s = b.as_slice();
            // SAFETY: `u64` and `i64` have identical size/alignment, and bitwise/shift
            // semantics treat `u64 as i64` as the identical 64-bit pattern.
            Some(unsafe { std::slice::from_raw_parts(s.as_ptr() as *const i64, s.len()) })
        }
        _ => None,
    }
}

#[inline]
fn fill_i64_chunk<'a>(
    col: &'a Column,
    start: usize,
    len: usize,
    buf: &'a mut [i64; BITWISE_CHUNK_LEN],
) -> &'a [i64] {
    if let Some(s) = as_i64_bits(col) {
        return &s[start..start + len];
    }
    let end = start + len;
    let Column::Number(num) = col else {
        unreachable!("expected integer column, got {}", col.data_type())
    };
    match num {
        NumberColumn::Int64(_) | NumberColumn::UInt64(_) => unreachable!(),
        NumberColumn::Int32(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as i64;
            }
            &buf[..len]
        }
        NumberColumn::UInt32(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as i64;
            }
            &buf[..len]
        }
        NumberColumn::Int16(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as i64;
            }
            &buf[..len]
        }
        NumberColumn::UInt16(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as i64;
            }
            &buf[..len]
        }
        NumberColumn::Int8(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as i64;
            }
            &buf[..len]
        }
        NumberColumn::UInt8(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as i64;
            }
            &buf[..len]
        }
        _ => unreachable!("expected integer column, got {}", col.data_type()),
    }
}

#[inline]
fn fill_u64_chunk<'a>(
    col: &'a Column,
    start: usize,
    len: usize,
    buf: &'a mut [u64; BITWISE_CHUNK_LEN],
) -> &'a [u64] {
    let end = start + len;
    let Column::Number(num) = col else {
        unreachable!("expected unsigned integer column, got {}", col.data_type())
    };
    match num {
        NumberColumn::UInt64(b) => &b.as_slice()[start..end],
        NumberColumn::UInt32(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        NumberColumn::UInt16(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        NumberColumn::UInt8(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as u64;
            }
            &buf[..len]
        }
        _ => unreachable!("expected unsigned integer column, got {}", col.data_type()),
    }
}

fn integer_scalar_to_i64(scalar: &Scalar) -> i64 {
    let Scalar::Number(num) = scalar else {
        unreachable!("bitwise operation expects integer scalar, got {scalar:?}")
    };
    match *num {
        NumberScalar::UInt8(v) => v as i64,
        NumberScalar::UInt16(v) => v as i64,
        NumberScalar::UInt32(v) => v as i64,
        NumberScalar::UInt64(v) => v as i64,
        NumberScalar::Int8(v) => v as i64,
        NumberScalar::Int16(v) => v as i64,
        NumberScalar::Int32(v) => v as i64,
        NumberScalar::Int64(v) => v,
        other => unreachable!("bitwise operation expects integer scalar, got {other:?}"),
    }
}

fn integer_scalar_to_u64(scalar: &Scalar) -> u64 {
    let Scalar::Number(num) = scalar else {
        unreachable!("shift operation expects unsigned integer scalar, got {scalar:?}")
    };
    match *num {
        NumberScalar::UInt8(v) => v as u64,
        NumberScalar::UInt16(v) => v as u64,
        NumberScalar::UInt32(v) => v as u64,
        NumberScalar::UInt64(v) => v,
        other => unreachable!("shift operation expects unsigned integer scalar, got {other:?}"),
    }
}

#[derive(Clone, Copy)]
enum BitwiseOpKind {
    And,
    Or,
    Xor,
}

impl BitwiseOpKind {
    #[inline(always)]
    fn apply(self, a: i64, b: i64) -> i64 {
        match self {
            BitwiseOpKind::And => a.bitand(b),
            BitwiseOpKind::Or => a.bitor(b),
            BitwiseOpKind::Xor => a.bitxor(b),
        }
    }
}

#[derive(Clone, Copy)]
struct FusedBitwiseEval {
    op: BitwiseOpKind,
}

#[inline]
fn bitwise_slices<L: Copy + AsPrimitive<i64>, R: Copy + AsPrimitive<i64>>(
    l: &[L],
    r: &[R],
    op: BitwiseOpKind,
) -> Column {
    let out: Buffer<i64> = match op {
        BitwiseOpKind::And => l
            .iter()
            .zip(r.iter())
            .map(|(&a, &b)| a.as_().bitand(b.as_()))
            .collect(),
        BitwiseOpKind::Or => l
            .iter()
            .zip(r.iter())
            .map(|(&a, &b)| a.as_().bitor(b.as_()))
            .collect(),
        BitwiseOpKind::Xor => l
            .iter()
            .zip(r.iter())
            .map(|(&a, &b)| a.as_().bitxor(b.as_()))
            .collect(),
    };
    Column::Number(NumberColumn::Int64(out))
}

fn eval_bitwise_col_col(lhs: &Column, rhs: &Column, op: BitwiseOpKind) -> Column {
    // Hot direct fused paths (0 temp buffer, single SIMD pass):
    // - All 64-bit integer pairs ({i64, u64} x {i64, u64})
    // - 64-bit x i32 / u32, and same-type i32 / u32
    if let (Some(l), Some(r)) = (as_i64_bits(lhs), as_i64_bits(rhs)) {
        return bitwise_slices(l, r, op);
    }
    if let (Some(l), Column::Number(NumberColumn::Int32(r))) = (as_i64_bits(lhs), rhs) {
        return bitwise_slices(l, r.as_slice(), op);
    }
    if let (Column::Number(NumberColumn::Int32(l)), Some(r)) = (lhs, as_i64_bits(rhs)) {
        return bitwise_slices(r, l.as_slice(), op);
    }
    if let (Some(l), Column::Number(NumberColumn::UInt32(r))) = (as_i64_bits(lhs), rhs) {
        return bitwise_slices(l, r.as_slice(), op);
    }
    if let (Column::Number(NumberColumn::UInt32(l)), Some(r)) = (lhs, as_i64_bits(rhs)) {
        return bitwise_slices(r, l.as_slice(), op);
    }
    if let (Column::Number(NumberColumn::Int32(l)), Column::Number(NumberColumn::Int32(r))) =
        (lhs, rhs)
    {
        return bitwise_slices(l.as_slice(), r.as_slice(), op);
    }
    if let (Column::Number(NumberColumn::UInt32(l)), Column::Number(NumberColumn::UInt32(r))) =
        (lhs, rhs)
    {
        return bitwise_slices(l.as_slice(), r.as_slice(), op);
    }

    let num_rows = lhs.len();
    let mut out = Vec::with_capacity(num_rows);
    let mut buf_l = [0i64; BITWISE_CHUNK_LEN];
    let mut buf_r = [0i64; BITWISE_CHUNK_LEN];
    let mut start = 0;
    while start < num_rows {
        let len = (num_rows - start).min(BITWISE_CHUNK_LEN);
        let sl = fill_i64_chunk(lhs, start, len, &mut buf_l);
        let sr = fill_i64_chunk(rhs, start, len, &mut buf_r);
        match op {
            BitwiseOpKind::And => out.extend(sl.iter().zip(sr.iter()).map(|(&a, &b)| a.bitand(b))),
            BitwiseOpKind::Or => out.extend(sl.iter().zip(sr.iter()).map(|(&a, &b)| a.bitor(b))),
            BitwiseOpKind::Xor => out.extend(sl.iter().zip(sr.iter()).map(|(&a, &b)| a.bitxor(b))),
        }
        start += len;
    }
    Column::Number(NumberColumn::Int64(out.into()))
}

fn eval_bitwise_col_scalar(lhs: &Column, rhs: &Scalar, op: BitwiseOpKind) -> Column {
    let b = integer_scalar_to_i64(rhs);
    if let Some(l) = as_i64_bits(lhs) {
        let out: Buffer<i64> = match op {
            BitwiseOpKind::And => l.iter().map(|&a| a.bitand(b)).collect(),
            BitwiseOpKind::Or => l.iter().map(|&a| a.bitor(b)).collect(),
            BitwiseOpKind::Xor => l.iter().map(|&a| a.bitxor(b)).collect(),
        };
        return Column::Number(NumberColumn::Int64(out));
    }
    let num_rows = lhs.len();
    let mut out = Vec::with_capacity(num_rows);
    let mut buf_l = [0i64; BITWISE_CHUNK_LEN];
    let mut start = 0;
    while start < num_rows {
        let len = (num_rows - start).min(BITWISE_CHUNK_LEN);
        let sl = fill_i64_chunk(lhs, start, len, &mut buf_l);
        match op {
            BitwiseOpKind::And => out.extend(sl.iter().map(|&a| a.bitand(b))),
            BitwiseOpKind::Or => out.extend(sl.iter().map(|&a| a.bitor(b))),
            BitwiseOpKind::Xor => out.extend(sl.iter().map(|&a| a.bitxor(b))),
        }
        start += len;
    }
    Column::Number(NumberColumn::Int64(out.into()))
}

impl ScalarFunction for FusedBitwiseEval {
    fn eval(&self, args: &[Value<AnyType>], _ctx: &mut EvalContext) -> Value<AnyType> {
        match (&args[0], &args[1]) {
            (Value::Column(l), Value::Column(r)) => {
                Value::Column(eval_bitwise_col_col(l, r, self.op))
            }
            (Value::Column(l), Value::Scalar(r)) => {
                Value::Column(eval_bitwise_col_scalar(l, r, self.op))
            }
            (Value::Scalar(l), Value::Column(r)) => {
                Value::Column(eval_bitwise_col_scalar(r, l, self.op))
            }
            (Value::Scalar(l), Value::Scalar(r)) => {
                Value::Scalar(Scalar::Number(NumberScalar::Int64(
                    self.op
                        .apply(integer_scalar_to_i64(l), integer_scalar_to_i64(r)),
                )))
            }
        }
    }
}

#[derive(Clone, Copy)]
enum ShiftOpKind {
    Left,
    Right,
}

#[derive(Clone, Copy)]
struct FusedShiftEval {
    op: ShiftOpKind,
}

#[inline]
fn shift_slices<R: Copy + AsPrimitive<u64>>(l: &[i64], r: &[R], op: ShiftOpKind) -> Column {
    let out: Buffer<i64> = match op {
        ShiftOpKind::Left => l
            .iter()
            .zip(r.iter())
            .map(|(&a, &b)| a << b.as_())
            .collect(),
        ShiftOpKind::Right => l
            .iter()
            .zip(r.iter())
            .map(|(&a, &b)| a >> b.as_())
            .collect(),
    };
    Column::Number(NumberColumn::Int64(out))
}

impl ScalarFunction for FusedShiftEval {
    fn eval(&self, args: &[Value<AnyType>], _ctx: &mut EvalContext) -> Value<AnyType> {
        match (&args[0], &args[1]) {
            (Value::Column(lhs), Value::Column(rhs)) => {
                if let Some(l) = as_i64_bits(lhs) {
                    match rhs {
                        Column::Number(NumberColumn::UInt8(r)) => {
                            return Value::Column(shift_slices(l, r.as_slice(), self.op));
                        }
                        Column::Number(NumberColumn::UInt64(r)) => {
                            return Value::Column(shift_slices(l, r.as_slice(), self.op));
                        }
                        Column::Number(NumberColumn::UInt32(r)) => {
                            return Value::Column(shift_slices(l, r.as_slice(), self.op));
                        }
                        _ => {}
                    }
                }
                let num_rows = lhs.len();
                let mut out = Vec::with_capacity(num_rows);
                let mut buf_l = [0i64; BITWISE_CHUNK_LEN];
                let mut buf_r = [0u64; BITWISE_CHUNK_LEN];
                let mut start = 0;
                while start < num_rows {
                    let len = (num_rows - start).min(BITWISE_CHUNK_LEN);
                    let sl = fill_i64_chunk(lhs, start, len, &mut buf_l);
                    let sr = fill_u64_chunk(rhs, start, len, &mut buf_r);
                    match self.op {
                        ShiftOpKind::Left => {
                            out.extend(sl.iter().zip(sr.iter()).map(|(&a, &b)| a << b))
                        }
                        ShiftOpKind::Right => {
                            out.extend(sl.iter().zip(sr.iter()).map(|(&a, &b)| a >> b))
                        }
                    }
                    start += len;
                }
                Value::Column(Column::Number(NumberColumn::Int64(out.into())))
            }
            (Value::Column(lhs), Value::Scalar(rhs)) => {
                let b = integer_scalar_to_u64(rhs);
                if let Some(l) = as_i64_bits(lhs) {
                    let out: Buffer<i64> = match self.op {
                        ShiftOpKind::Left => l.iter().map(|&a| a << b).collect(),
                        ShiftOpKind::Right => l.iter().map(|&a| a >> b).collect(),
                    };
                    return Value::Column(Column::Number(NumberColumn::Int64(out)));
                }
                let num_rows = lhs.len();
                let mut out = Vec::with_capacity(num_rows);
                let mut buf_l = [0i64; BITWISE_CHUNK_LEN];
                let mut start = 0;
                while start < num_rows {
                    let len = (num_rows - start).min(BITWISE_CHUNK_LEN);
                    let sl = fill_i64_chunk(lhs, start, len, &mut buf_l);
                    match self.op {
                        ShiftOpKind::Left => out.extend(sl.iter().map(|&a| a << b)),
                        ShiftOpKind::Right => out.extend(sl.iter().map(|&a| a >> b)),
                    }
                    start += len;
                }
                Value::Column(Column::Number(NumberColumn::Int64(out.into())))
            }
            (Value::Scalar(lhs), Value::Column(rhs)) => {
                let num_rows = rhs.len();
                let a = integer_scalar_to_i64(lhs);
                let mut out = Vec::with_capacity(num_rows);
                let mut buf_r = [0u64; BITWISE_CHUNK_LEN];
                let mut start = 0;
                while start < num_rows {
                    let len = (num_rows - start).min(BITWISE_CHUNK_LEN);
                    let sr = fill_u64_chunk(rhs, start, len, &mut buf_r);
                    match self.op {
                        ShiftOpKind::Left => out.extend(sr.iter().map(|&b| a << b)),
                        ShiftOpKind::Right => out.extend(sr.iter().map(|&b| a >> b)),
                    }
                    start += len;
                }
                Value::Column(Column::Number(NumberColumn::Int64(out.into())))
            }
            (Value::Scalar(lhs), Value::Scalar(rhs)) => {
                let a = integer_scalar_to_i64(lhs);
                let b = integer_scalar_to_u64(rhs);
                let v = match self.op {
                    ShiftOpKind::Left => a << b,
                    ShiftOpKind::Right => a >> b,
                };
                Value::Scalar(Scalar::Number(NumberScalar::Int64(v)))
            }
        }
    }
}

fn register_erased_binary_i64(
    registry: &mut FunctionRegistry,
    name: &str,
    left: NumberDataType,
    right: NumberDataType,
    full_domain: &Arc<dyn ScalarFunctionDomain>,
    eval: impl ScalarFunction + Copy,
) {
    registry
        .scalar_builder(name)
        .erased_passthrough_nullable(
            vec![DataType::Number(left), DataType::Number(right)],
            DataType::Number(NumberDataType::Int64),
            Arc::clone(full_domain),
            Box::new(eval),
            Box::new(eval),
        )
        .register();
}

pub fn register_binary_arithmetic(registry: &mut FunctionRegistry) {
    let full_domain: Arc<dyn ScalarFunctionDomain> = Arc::new(FunctionDomain::<AnyType>::Full);

    // register bitwise operation : AND/OR/XOR
    for &left in ALL_INTEGER_TYPES {
        for &right in ALL_INTEGER_TYPES {
            register_erased_binary_i64(
                registry,
                "bit_and",
                left,
                right,
                &full_domain,
                FusedBitwiseEval {
                    op: BitwiseOpKind::And,
                },
            );
            register_erased_binary_i64(
                registry,
                "bit_or",
                left,
                right,
                &full_domain,
                FusedBitwiseEval {
                    op: BitwiseOpKind::Or,
                },
            );
            register_erased_binary_i64(
                registry,
                "bit_xor",
                left,
                right,
                &full_domain,
                FusedBitwiseEval {
                    op: BitwiseOpKind::Xor,
                },
            );
        }
    }

    // register shift operation : shift left/shift right
    for &left in ALL_INTEGER_TYPES {
        for &right in ALL_UNSIGNED_INTEGER_TYPES {
            register_erased_binary_i64(
                registry,
                "bit_shift_left",
                left,
                right,
                &full_domain,
                FusedShiftEval {
                    op: ShiftOpKind::Left,
                },
            );
            register_erased_binary_i64(
                registry,
                "bit_shift_right",
                left,
                right,
                &full_domain,
                FusedShiftEval {
                    op: ShiftOpKind::Right,
                },
            );
        }
    }
}

macro_rules! register_bitwise_not {
    ( $n:ty, $registry:expr) => {
        type N = $n;
        $registry.register_1_arg::<NumberType<N>, NumberType<i64>, _>(
            "bit_not",
            |_, _| FunctionDomain::Full,
            |a, _| !(AsPrimitive::<i64>::as_(a)),
        );
    };
}

macro_rules! register_unary_arithmetic {
    ( $n:ty, $registry:expr) => {{
        register_bitwise_not!($n, $registry);
    }};
}

pub fn register_unary_arithmetic(registry: &mut FunctionRegistry) {
    for dest_ty in ALL_INTEGER_TYPES {
        with_integer_mapped_type!(|DEST_TYPE| match dest_ty {
            NumberDataType::DEST_TYPE => {
                register_unary_arithmetic!(DEST_TYPE, registry);
            }
            _ => unreachable!(),
        });
    }
}

fn register_unary_minus(registry: &mut FunctionRegistry) {
    for num_ty in ALL_NUMBER_CLASSES {
        with_number_mapped_type_without_64!(|NUM_TYPE| match num_ty {
            NumberClass::NUM_TYPE => {
                type T = <NUM_TYPE as ResultTypeOfUnary>::Negate;
                registry.register_1_arg::<NumberType<NUM_TYPE>, NumberType<T>, _>(
                    "minus",
                    |_, val| {
                        let min = -(AsPrimitive::<T>::as_(val.max));
                        let max = -(AsPrimitive::<T>::as_(val.min));
                        // NaN is the greatest float and its own negation: the negation of a
                        // domain with a NaN, such as the full domain, is not between the
                        // negations of its bounds.
                        if min > max {
                            return FunctionDomain::Full;
                        }
                        FunctionDomain::Domain(SimpleDomain::<T> { min, max })
                    },
                    |a, _| -(AsPrimitive::<T>::as_(a)),
                );
            }
            NumberClass::UInt64 => {
                registry
                    .scalar_builder("minus")
                    .function()
                    .typed_1_arg::<NumberType<u64>, NumberType<i64>>()
                    .passthrough_nullable()
                    .calc_domain(|_, val| {
                        let min = (val.max as i128).wrapping_neg();
                        let max = (val.min as i128).wrapping_neg();

                        if min < i64::MIN as i128 || max > i64::MAX as i128 {
                            return FunctionDomain::MayThrow;
                        }

                        FunctionDomain::Domain(SimpleDomain::<i64> {
                            min: min as i64,
                            max: max as i64,
                        })
                    })
                    .each_row_throw(|a, _| {
                        let val = (a as i128).wrapping_neg();
                        if val < i64::MIN as i128 {
                            Err("number overflowed")
                        } else {
                            Ok(val as i64)
                        }
                    })
                    .register();
            }
            NumberClass::Int64 => {
                registry
                    .scalar_builder("minus")
                    .function()
                    .typed_1_arg::<NumberType<i64>, NumberType<i64>>()
                    .passthrough_nullable()
                    .calc_domain(|_, val| {
                        let min = val.max.checked_neg();
                        let max = val.min.checked_neg();
                        if min.is_none() || max.is_none() {
                            return FunctionDomain::MayThrow;
                        }
                        FunctionDomain::Domain(SimpleDomain::<i64> {
                            min: min.unwrap(),
                            max: max.unwrap(),
                        })
                    })
                    .each_row_throw(|a, _| match a.checked_neg() {
                        Some(a) => Ok(a),
                        None => Err("number overflowed"),
                    })
                    .register();
            }
            NumberClass::Decimal128 | NumberClass::Decimal256 => {}
        });
    }
}

#[inline]
fn parse_number<T>(
    s: &str,
    number_datatype: &NumberDataType,
    rounding_mode: bool,
) -> Result<T, <T as FromStr>::Err>
where
    T: FromStr + num_traits::Num,
{
    let s = s.trim();
    match s.parse::<T>() {
        Ok(v) => Ok(v),
        Err(e) => {
            if !number_datatype.is_float() {
                let decimal_pro = number_datatype.get_decimal_properties().unwrap();
                let (res, _) =
                    read_decimal_with_size::<i128>(s.as_bytes(), decimal_pro, true, rounding_mode)
                        .map_err(|_| e)?;
                format!("{}", res).parse::<T>()
            } else {
                Err(e)
            }
        }
    }
}

fn register_string_to_number(registry: &mut FunctionRegistry) {
    for dest_type in ALL_NUMERICS_TYPES {
        with_number_mapped_type!(|DEST_TYPE| match dest_type {
            NumberDataType::DEST_TYPE => {
                let name = format!("to_{dest_type}").to_lowercase();
                let data_type = DEST_TYPE::data_type();
                registry
                    .scalar_builder(&name)
                    .function()
                    .typed_1_arg::<StringType, NumberType<DEST_TYPE>>()
                    .passthrough_nullable()
                    .calc_domain(|_, _| FunctionDomain::MayThrow)
                    .vectorized(try_vectorize_with_builder_1_arg::<
                        StringType,
                        NumberType<DEST_TYPE>,
                        _,
                    >(
                        move |val, output, ctx| match parse_number::<
                        DEST_TYPE,
                    >(
                        val,
                        &data_type,
                        ctx.func_ctx.rounding_mode,
                    ) {
                        Ok(new_val) => {
                            output.push(new_val);
                            Ok(())
                        }
                        Err(e) => {
                            output.push(DEST_TYPE::default());
                            Err(e)
                        }
                    }
                    ))
                    .register();

                let name = format!("try_to_{dest_type}").to_lowercase();
                let data_type = DEST_TYPE::data_type();
                registry
                    .register_combine_nullable_1_arg::<StringType, NumberType<DEST_TYPE>, _, _>(
                        &name,
                        |_, _| FunctionDomain::Full,
                        vectorize_with_builder_1_arg::<
                            StringType,
                            NullableType<NumberType<DEST_TYPE>>,
                        >(move |val, output, ctx| {
                            if let Ok(new_val) = parse_number::<DEST_TYPE>(
                                val,
                                &data_type,
                                ctx.func_ctx.rounding_mode,
                            ) {
                                output.push(new_val);
                            } else {
                                output.push_null();
                            }
                        }),
                    );
            }
        });
    }
}

fn format_number<T>(value: T) -> String
where
    T: Number,
    T::Native: From<T>,
{
    let options = T::lexical_options();
    const FORMAT: u128 = lexical_core::format::STANDARD;
    let mut buffer = vec![0; T::Native::FORMATTED_SIZE_DECIMAL];
    let len = lexical_core::write_with_options::<_, FORMAT>(
        T::Native::from(value),
        &mut buffer,
        &options,
    )
    .len();
    buffer.truncate(len);
    unsafe { String::from_utf8_unchecked(buffer) }
}

pub fn register_number_to_string(registry: &mut FunctionRegistry) {
    for src_type in ALL_NUMBER_CLASSES {
        with_number_mapped_type!(|NUM_TYPE| match src_type {
            NumberClass::NUM_TYPE => {
                registry
                    .scalar_builder("to_string")
                    .function()
                    .typed_1_arg::<NumberType<NUM_TYPE>, StringType>()
                    .passthrough_nullable()
                    .calc_domain(|_, _| FunctionDomain::Full)
                    .vectorized(|from, _| match from {
                        Value::Scalar(s) => Value::Scalar(format_number(s)),
                        Value::Column(from) => {
                            let options = NUM_TYPE::lexical_options();
                            const FORMAT: u128 = lexical_core::format::STANDARD;
                            type Native = <NUM_TYPE as Number>::Native;
                            let mut builder = StringColumnBuilder::with_capacity(from.len());

                            unsafe {
                                builder.row_buffer.resize(
                                    <NUM_TYPE as Number>::Native::FORMATTED_SIZE_DECIMAL,
                                    0,
                                );
                                for x in from.iter() {
                                    let len = lexical_core::write_with_options::<_, FORMAT>(
                                        Native::from(*x),
                                        &mut builder.row_buffer[0..],
                                        &options,
                                    )
                                    .len();
                                    builder.data.push_value(std::str::from_utf8_unchecked(
                                        &builder.row_buffer[0..len],
                                    ));
                                }
                            }
                            Value::Column(builder.build())
                        }
                    })
                    .register();
                registry.register_combine_nullable_1_arg::<NumberType<NUM_TYPE>, StringType, _, _>(
                    "try_to_string",
                    |_, _| FunctionDomain::Full,
                    |from, _| match from {
                        Value::Scalar(s) => Value::Scalar(Some(format_number(s))),
                        Value::Column(from) => {
                            let options = NUM_TYPE::lexical_options();
                            const FORMAT: u128 = lexical_core::format::STANDARD;
                            type Native = <NUM_TYPE as Number>::Native;
                            let mut builder = StringColumnBuilder::with_capacity(from.len());

                            unsafe {
                                builder.row_buffer.resize(
                                    <NUM_TYPE as Number>::Native::FORMATTED_SIZE_DECIMAL,
                                    0,
                                );
                                for x in from.iter() {
                                    let len = lexical_core::write_with_options::<_, FORMAT>(
                                        Native::from(*x),
                                        &mut builder.row_buffer[0..],
                                        &options,
                                    )
                                    .len();
                                    builder.data.push_value(std::str::from_utf8_unchecked(
                                        &builder.row_buffer[0..len],
                                    ));
                                }
                            }
                            let result = builder.build();
                            Value::Column(NullableColumn::new(
                                result,
                                Bitmap::new_constant(true, from.len()),
                            ))
                        }
                    },
                );
            }
            NumberClass::Decimal128 => {
                register_decimal_to_string(registry)
            }
            NumberClass::Decimal256 => {
                // already registered in Decimal128 branch
            }
        });
    }
}

#[derive(Clone, Copy)]
enum NumberCastMode {
    Lossless,
    Lossy,
    Round,
}

#[derive(Clone, Copy)]
struct NumberCastDomain {
    dst: NumberDataType,
    mode: NumberCastMode,
    is_try: bool,
}

fn overflow_cast_domain_erased<D: Number>(
    src: &NumberDomain,
    round: bool,
) -> (SimpleDomain<D>, bool) {
    macro_rules! do_cast {
        ($d:expr) => {{
            if round {
                let min = AsPrimitive::<f64>::as_($d.min);
                let max = AsPrimitive::<f64>::as_($d.max);
                let round_domain = SimpleDomain::<F64> {
                    min: min.round().into(),
                    max: max.round().into(),
                };
                round_domain.overflow_cast()
            } else {
                $d.overflow_cast()
            }
        }};
    }
    match src {
        NumberDomain::UInt8(d) => do_cast!(d),
        NumberDomain::UInt16(d) => do_cast!(d),
        NumberDomain::UInt32(d) => do_cast!(d),
        NumberDomain::UInt64(d) => do_cast!(d),
        NumberDomain::Int8(d) => do_cast!(d),
        NumberDomain::Int16(d) => do_cast!(d),
        NumberDomain::Int32(d) => do_cast!(d),
        NumberDomain::Int64(d) => do_cast!(d),
        NumberDomain::Float32(d) => do_cast!(d),
        NumberDomain::Float64(d) => do_cast!(d),
    }
}

impl ScalarFunctionDomain for NumberCastDomain {
    fn domain_eval(
        &self,
        func_ctx: &FunctionContext,
        domains: &[Domain],
    ) -> FunctionDomain<AnyType> {
        let Domain::Number(src) = &domains[0] else {
            return FunctionDomain::Full;
        };
        let round = matches!(self.mode, NumberCastMode::Round) && func_ctx.rounding_mode;
        with_number_mapped_type!(|D| match self.dst {
            NumberDataType::D => {
                let (domain, overflowing) = overflow_cast_domain_erased::<D>(src, round);
                if matches!(self.mode, NumberCastMode::Lossless) {
                    debug_assert!(!overflowing);
                }
                if self.is_try {
                    let has_null = !matches!(self.mode, NumberCastMode::Lossless) && overflowing;
                    FunctionDomain::Domain(NullableType::<NumberType<D>>::upcast_domain(
                        NullableDomain {
                            has_null,
                            value: Some(Box::new(domain)),
                        },
                    ))
                } else if !matches!(self.mode, NumberCastMode::Lossless) && overflowing {
                    FunctionDomain::MayThrowDomain(NumberType::<D>::upcast_domain(domain))
                } else {
                    FunctionDomain::Domain(NumberType::<D>::upcast_domain(domain))
                }
            }
        })
    }
}

#[derive(Clone, Copy)]
struct FusedNumberCastEval {
    eval_fn: fn(&Value<AnyType>, &mut EvalContext) -> Value<AnyType>,
}

impl ScalarFunction for FusedNumberCastEval {
    fn eval(&self, args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType> {
        (self.eval_fn)(&args[0], ctx)
    }
}

#[cold]
#[inline(never)]
fn set_overflow_row(ctx: &mut EvalContext, row: usize) {
    ctx.set_error(row, "number overflowed");
}

#[cold]
#[inline(never)]
fn set_overflow_all(ctx: &mut EvalContext) {
    ctx.set_all_error("number overflowed");
}

fn eval_lossless_cast<S: Number + AsPrimitive<D>, D: Number>(
    arg: &Value<AnyType>,
    _ctx: &mut EvalContext,
) -> Value<AnyType> {
    match arg {
        Value::Scalar(s) => {
            let v = NumberType::<S>::try_downcast_scalar(&s.as_ref()).unwrap();
            Value::Scalar(Scalar::Number(D::upcast_scalar(v.as_())))
        }
        Value::Column(c) => {
            let col = NumberType::<S>::try_downcast_column(c).unwrap();
            let mut out = Vec::with_capacity(col.len());
            out.extend(col.iter().map(|&v| v.as_()));
            Value::Column(NumberType::<D>::upcast_column(Buffer::from(out)))
        }
    }
}

fn eval_try_lossless_cast<S: Number + AsPrimitive<D>, D: Number>(
    arg: &Value<AnyType>,
    _ctx: &mut EvalContext,
) -> Value<AnyType> {
    match arg {
        Value::Scalar(s) => {
            let v = NumberType::<S>::try_downcast_scalar(&s.as_ref()).unwrap();
            Value::Scalar(Scalar::Number(D::upcast_scalar(v.as_())))
        }
        Value::Column(c) => {
            let col = NumberType::<S>::try_downcast_column(c).unwrap();
            let out: Buffer<D> = col.iter().map(|&v| v.as_()).collect();
            let len = out.len();
            Value::Column(Column::Nullable(Box::new(NullableColumn::new(
                NumberType::<D>::upcast_column(out),
                Bitmap::new_constant(true, len),
            ))))
        }
    }
}

fn eval_lossy_cast<S: Number, D: Number>(
    arg: &Value<AnyType>,
    ctx: &mut EvalContext,
) -> Value<AnyType> {
    match arg {
        Value::Scalar(s) => {
            let v = NumberType::<S>::try_downcast_scalar(&s.as_ref()).unwrap();
            match num_traits::cast::cast::<S, D>(v) {
                Some(res) => Value::Scalar(Scalar::Number(D::upcast_scalar(res))),
                None => {
                    set_overflow_all(ctx);
                    Value::Scalar(Scalar::Number(D::upcast_scalar(D::default())))
                }
            }
        }
        Value::Column(c) => {
            let col = NumberType::<S>::try_downcast_column(c).unwrap();
            let mut out = Vec::with_capacity(col.len());
            for (row, &v) in col.iter().enumerate() {
                match num_traits::cast::cast::<S, D>(v) {
                    Some(res) => out.push(res),
                    None => {
                        out.push(D::default());
                        set_overflow_row(ctx, row);
                    }
                }
            }
            Value::Column(NumberType::<D>::upcast_column(out.into()))
        }
    }
}

fn eval_try_lossy_cast<S: Number, D: Number>(
    arg: &Value<AnyType>,
    _ctx: &mut EvalContext,
) -> Value<AnyType> {
    match arg {
        Value::Scalar(s) => {
            let v = NumberType::<S>::try_downcast_scalar(&s.as_ref()).unwrap();
            match num_traits::cast::cast::<S, D>(v) {
                Some(res) => Value::Scalar(Scalar::Number(D::upcast_scalar(res))),
                None => Value::Scalar(Scalar::Null),
            }
        }
        Value::Column(c) => {
            let col = NumberType::<S>::try_downcast_column(c).unwrap();
            let mut out = Vec::with_capacity(col.len());
            let mut validity = MutableBitmap::with_capacity(col.len());
            for &v in col.iter() {
                match num_traits::cast::cast::<S, D>(v) {
                    Some(res) => {
                        out.push(res);
                        validity.push(true);
                    }
                    None => {
                        out.push(D::default());
                        validity.push(false);
                    }
                }
            }
            Value::Column(Column::Nullable(Box::new(NullableColumn::new(
                NumberType::<D>::upcast_column(out.into()),
                validity.into(),
            ))))
        }
    }
}

fn eval_round_cast<S: Number + AsPrimitive<f64>, D: Number>(
    arg: &Value<AnyType>,
    ctx: &mut EvalContext,
) -> Value<AnyType> {
    if !ctx.func_ctx.rounding_mode {
        return eval_lossy_cast::<S, D>(arg, ctx);
    }
    match arg {
        Value::Scalar(s) => {
            let v: f64 = NumberType::<S>::try_downcast_scalar(&s.as_ref())
                .unwrap()
                .as_();
            match num_traits::cast::cast::<f64, D>(v.round()) {
                Some(res) => Value::Scalar(Scalar::Number(D::upcast_scalar(res))),
                None => {
                    set_overflow_all(ctx);
                    Value::Scalar(Scalar::Number(D::upcast_scalar(D::default())))
                }
            }
        }
        Value::Column(c) => {
            let col = NumberType::<S>::try_downcast_column(c).unwrap();
            let mut out = Vec::with_capacity(col.len());
            for (row, &v) in col.iter().enumerate() {
                let vf: f64 = v.as_();
                match num_traits::cast::cast::<f64, D>(vf.round()) {
                    Some(res) => out.push(res),
                    None => {
                        out.push(D::default());
                        set_overflow_row(ctx, row);
                    }
                }
            }
            Value::Column(NumberType::<D>::upcast_column(out.into()))
        }
    }
}

fn eval_try_round_cast<S: Number + AsPrimitive<f64>, D: Number>(
    arg: &Value<AnyType>,
    ctx: &mut EvalContext,
) -> Value<AnyType> {
    if !ctx.func_ctx.rounding_mode {
        return eval_try_lossy_cast::<S, D>(arg, ctx);
    }
    match arg {
        Value::Scalar(s) => {
            let v: f64 = NumberType::<S>::try_downcast_scalar(&s.as_ref())
                .unwrap()
                .as_();
            match num_traits::cast::cast::<f64, D>(v.round()) {
                Some(res) => Value::Scalar(Scalar::Number(D::upcast_scalar(res))),
                None => Value::Scalar(Scalar::Null),
            }
        }
        Value::Column(c) => {
            let col = NumberType::<S>::try_downcast_column(c).unwrap();
            let mut out = Vec::with_capacity(col.len());
            let mut validity = MutableBitmap::with_capacity(col.len());
            for &v in col.iter() {
                let vf: f64 = v.as_();
                match num_traits::cast::cast::<f64, D>(vf.round()) {
                    Some(res) => {
                        out.push(res);
                        validity.push(true);
                    }
                    None => {
                        out.push(D::default());
                        validity.push(false);
                    }
                }
            }
            Value::Column(Column::Nullable(Box::new(NullableColumn::new(
                NumberType::<D>::upcast_column(out.into()),
                validity.into(),
            ))))
        }
    }
}

fn register_erased_number_cast(
    registry: &mut FunctionRegistry,
    name: &str,
    src: NumberDataType,
    dst: NumberDataType,
    mode: NumberCastMode,
    is_try: bool,
    eval_fn: fn(&Value<AnyType>, &mut EvalContext) -> Value<AnyType>,
) {
    let domain: Arc<dyn ScalarFunctionDomain> = Arc::new(NumberCastDomain { dst, mode, is_try });
    let eval = FusedNumberCastEval { eval_fn };
    if is_try {
        registry
            .scalar_builder(name)
            .erased_combine_nullable(
                vec![DataType::Number(src)],
                DataType::Number(dst).wrap_nullable(),
                domain,
                Box::new(eval),
                Box::new(eval),
            )
            .register();
    } else {
        registry
            .scalar_builder(name)
            .erased_passthrough_nullable(
                vec![DataType::Number(src)],
                DataType::Number(dst),
                domain,
                Box::new(eval),
                Box::new(eval),
            )
            .register();
    }
}

pub fn register_number_to_number(registry: &mut FunctionRegistry) {
    // Compile-time table preserving exact `ALL_NUMERICS_TYPES x ALL_NUMBER_CLASSES`
    // registration order while instantiating ONLY the live cast mode (lossless,
    // round, or lossy) for each `(src, dst)` pair so zero dead cast kernels are
    // monomorphized.
    macro_rules! reg_one {
        ($dst:ty, $dst_dt:expr, $name:expr, $try_name:expr, lossless($src:ty, $src_dt:expr)) => {{
            const { assert!($src_dt.can_lossless_cast_to($dst_dt)) };
            register_erased_number_cast(
                registry,
                $name,
                $src_dt,
                $dst_dt,
                NumberCastMode::Lossless,
                false,
                eval_lossless_cast::<$src, $dst>,
            );
            register_erased_number_cast(
                registry,
                $try_name,
                $src_dt,
                $dst_dt,
                NumberCastMode::Lossless,
                true,
                eval_try_lossless_cast::<$src, $dst>,
            );
        }};
        ($dst:ty, $dst_dt:expr, $name:expr, $try_name:expr, round($src:ty, $src_dt:expr)) => {{
            const {
                assert!(
                    !$src_dt.can_lossless_cast_to($dst_dt) && $src_dt.need_round_cast_to($dst_dt)
                )
            };
            registry.register_rounding_dependent(|registry| {
                register_erased_number_cast(
                    registry,
                    $name,
                    $src_dt,
                    $dst_dt,
                    NumberCastMode::Round,
                    false,
                    eval_round_cast::<$src, $dst>,
                );
            });
            registry.register_rounding_dependent(|registry| {
                register_erased_number_cast(
                    registry,
                    $try_name,
                    $src_dt,
                    $dst_dt,
                    NumberCastMode::Round,
                    true,
                    eval_try_round_cast::<$src, $dst>,
                );
            });
        }};
        ($dst:ty, $dst_dt:expr, $name:expr, $try_name:expr, lossy($src:ty, $src_dt:expr)) => {{
            const {
                assert!(
                    !$src_dt.can_lossless_cast_to($dst_dt) && !$src_dt.need_round_cast_to($dst_dt)
                )
            };
            register_erased_number_cast(
                registry,
                $name,
                $src_dt,
                $dst_dt,
                NumberCastMode::Lossy,
                false,
                eval_lossy_cast::<$src, $dst>,
            );
            register_erased_number_cast(
                registry,
                $try_name,
                $src_dt,
                $dst_dt,
                NumberCastMode::Lossy,
                true,
                eval_try_lossy_cast::<$src, $dst>,
            );
        }};
    }

    macro_rules! reg_dest {
        (
            $dst:ty, $dst_dt:expr, $name:literal, $try_name:literal,
            int: [$($ik:ident($is:ty, $idt:expr)),* $(,)?],
            float: [$($fk:ident($fs:ty, $fdt:expr)),* $(,)?]
        ) => {{
            $(reg_one!($dst, $dst_dt, $name, $try_name, $ik($is, $idt));)*
            if matches!($dst_dt, NumberDataType::Float32) {
                register_decimal_to_float::<F32>(registry);
            }
            if matches!($dst_dt, NumberDataType::Float64) {
                register_decimal_to_float::<F64>(registry);
            }
            registry.register_rounding_dependent(register_decimal_to_int::<$dst>);
            $(reg_one!($dst, $dst_dt, $name, $try_name, $fk($fs, $fdt));)*
        }};
    }

    use NumberDataType as N;
    // Order matches `ALL_NUMBER_CLASSES`: u8, i8, u16, i16, u32, i32, u64, i64, Decimal, f32, f64.
    reg_dest!(u8, N::UInt8, "to_uint8", "try_to_uint8",
        int: [
            lossy(i8, N::Int8), lossy(u16, N::UInt16), lossy(i16, N::Int16),
            lossy(u32, N::UInt32), lossy(i32, N::Int32), lossy(u64, N::UInt64), lossy(i64, N::Int64),
        ],
        float: [round(F32, N::Float32), round(F64, N::Float64)]
    );
    reg_dest!(u16, N::UInt16, "to_uint16", "try_to_uint16",
        int: [
            lossless(u8, N::UInt8), lossy(i8, N::Int8), lossy(i16, N::Int16),
            lossy(u32, N::UInt32), lossy(i32, N::Int32), lossy(u64, N::UInt64), lossy(i64, N::Int64),
        ],
        float: [round(F32, N::Float32), round(F64, N::Float64)]
    );
    reg_dest!(u32, N::UInt32, "to_uint32", "try_to_uint32",
        int: [
            lossless(u8, N::UInt8), lossy(i8, N::Int8), lossless(u16, N::UInt16), lossy(i16, N::Int16),
            lossy(i32, N::Int32), lossy(u64, N::UInt64), lossy(i64, N::Int64),
        ],
        float: [round(F32, N::Float32), round(F64, N::Float64)]
    );
    reg_dest!(u64, N::UInt64, "to_uint64", "try_to_uint64",
        int: [
            lossless(u8, N::UInt8), lossy(i8, N::Int8), lossless(u16, N::UInt16), lossy(i16, N::Int16),
            lossless(u32, N::UInt32), lossy(i32, N::Int32), lossy(i64, N::Int64),
        ],
        float: [round(F32, N::Float32), round(F64, N::Float64)]
    );
    reg_dest!(i8, N::Int8, "to_int8", "try_to_int8",
        int: [
            lossy(u8, N::UInt8), lossy(u16, N::UInt16), lossy(i16, N::Int16),
            lossy(u32, N::UInt32), lossy(i32, N::Int32), lossy(u64, N::UInt64), lossy(i64, N::Int64),
        ],
        float: [round(F32, N::Float32), round(F64, N::Float64)]
    );
    reg_dest!(i16, N::Int16, "to_int16", "try_to_int16",
        int: [
            lossless(u8, N::UInt8), lossless(i8, N::Int8), lossy(u16, N::UInt16),
            lossy(u32, N::UInt32), lossy(i32, N::Int32), lossy(u64, N::UInt64), lossy(i64, N::Int64),
        ],
        float: [round(F32, N::Float32), round(F64, N::Float64)]
    );
    reg_dest!(i32, N::Int32, "to_int32", "try_to_int32",
        int: [
            lossless(u8, N::UInt8), lossless(i8, N::Int8), lossless(u16, N::UInt16), lossless(i16, N::Int16),
            lossy(u32, N::UInt32), lossy(u64, N::UInt64), lossy(i64, N::Int64),
        ],
        float: [round(F32, N::Float32), round(F64, N::Float64)]
    );
    reg_dest!(i64, N::Int64, "to_int64", "try_to_int64",
        int: [
            lossless(u8, N::UInt8), lossless(i8, N::Int8), lossless(u16, N::UInt16), lossless(i16, N::Int16),
            lossless(u32, N::UInt32), lossless(i32, N::Int32), lossy(u64, N::UInt64),
        ],
        float: [round(F32, N::Float32), round(F64, N::Float64)]
    );
    reg_dest!(F32, N::Float32, "to_float32", "try_to_float32",
        int: [
            lossless(u8, N::UInt8), lossless(i8, N::Int8), lossless(u16, N::UInt16), lossless(i16, N::Int16),
            lossy(u32, N::UInt32), lossy(i32, N::Int32), lossy(u64, N::UInt64), lossy(i64, N::Int64),
        ],
        float: [lossy(F64, N::Float64)]
    );
    reg_dest!(F64, N::Float64, "to_float64", "try_to_float64",
        int: [
            lossless(u8, N::UInt8), lossless(i8, N::Int8), lossless(u16, N::UInt16), lossless(i16, N::Int16),
            lossless(u32, N::UInt32), lossless(i32, N::Int32), lossy(u64, N::UInt64), lossy(i64, N::Int64),
        ],
        float: [lossless(F32, N::Float32)]
    );
}
