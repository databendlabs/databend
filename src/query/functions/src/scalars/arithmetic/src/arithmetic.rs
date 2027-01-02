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

#[derive(Clone, Copy)]
struct FusedBitwiseEval {
    col_col: fn(&Column, &Column) -> Column,
    col_scalar: fn(&Column, &Scalar) -> Column,
    scalar_col: fn(&Scalar, &Column) -> Column,
    scalar_scalar: fn(&Scalar, &Scalar) -> Scalar,
    swapped_col_col: bool,
}

impl ScalarFunction for FusedBitwiseEval {
    fn eval(&self, args: &[Value<AnyType>], _ctx: &mut EvalContext) -> Value<AnyType> {
        match (&args[0], &args[1]) {
            (Value::Column(l), Value::Column(r)) => {
                let (l, r) = if self.swapped_col_col { (r, l) } else { (l, r) };
                Value::Column((self.col_col)(l, r))
            }
            (Value::Column(l), Value::Scalar(r)) => Value::Column((self.col_scalar)(l, r)),
            (Value::Scalar(l), Value::Column(r)) => Value::Column((self.scalar_col)(l, r)),
            (Value::Scalar(l), Value::Scalar(r)) => Value::Scalar((self.scalar_scalar)(l, r)),
        }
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

trait BitwiseOp: Copy + 'static {
    fn apply(a: i64, b: i64) -> i64;
}

#[derive(Clone, Copy)]
struct BitAndOp;
impl BitwiseOp for BitAndOp {
    #[inline(always)]
    fn apply(a: i64, b: i64) -> i64 {
        a.bitand(b)
    }
}

#[derive(Clone, Copy)]
struct BitOrOp;
impl BitwiseOp for BitOrOp {
    #[inline(always)]
    fn apply(a: i64, b: i64) -> i64 {
        a.bitor(b)
    }
}

#[derive(Clone, Copy)]
struct BitXorOp;
impl BitwiseOp for BitXorOp {
    #[inline(always)]
    fn apply(a: i64, b: i64) -> i64 {
        a.bitxor(b)
    }
}

fn bitwise_col_col<L, R, Op>(lhs: &Column, rhs: &Column) -> Column
where
    L: Number + AsPrimitive<i64>,
    R: Number + AsPrimitive<i64>,
    Op: BitwiseOp,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let out: Vec<i64> = l
        .iter()
        .zip(r.iter())
        .map(|(&a, &b)| Op::apply(a.as_(), b.as_()))
        .collect();
    Column::Number(NumberColumn::Int64(out.into()))
}

fn bitwise_col_scalar<L, Op>(lhs: &Column, rhs: &Scalar) -> Column
where
    L: Number + AsPrimitive<i64>,
    Op: BitwiseOp,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let b = integer_scalar_to_i64(rhs);
    let out: Vec<i64> = l.iter().map(|&a| Op::apply(a.as_(), b)).collect();
    Column::Number(NumberColumn::Int64(out.into()))
}

fn bitwise_scalar_col<R, Op>(lhs: &Scalar, rhs: &Column) -> Column
where
    R: Number + AsPrimitive<i64>,
    Op: BitwiseOp,
{
    bitwise_col_scalar::<R, Op>(rhs, lhs)
}

fn bitwise_scalar_scalar<Op: BitwiseOp>(lhs: &Scalar, rhs: &Scalar) -> Scalar {
    Scalar::Number(NumberScalar::Int64(Op::apply(
        integer_scalar_to_i64(lhs),
        integer_scalar_to_i64(rhs),
    )))
}

trait ShiftOp: Copy + 'static {
    fn apply(a: i64, b: u64) -> i64;
}

#[derive(Clone, Copy)]
struct ShiftLeftOp;
impl ShiftOp for ShiftLeftOp {
    #[inline(always)]
    fn apply(a: i64, b: u64) -> i64 {
        a << b
    }
}

#[derive(Clone, Copy)]
struct ShiftRightOp;
impl ShiftOp for ShiftRightOp {
    #[inline(always)]
    fn apply(a: i64, b: u64) -> i64 {
        a >> b
    }
}

fn shift_col_col<L, R, Op>(lhs: &Column, rhs: &Column) -> Column
where
    L: Number + AsPrimitive<i64>,
    R: Number + AsPrimitive<u64>,
    Op: ShiftOp,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let out: Vec<i64> = l
        .iter()
        .zip(r.iter())
        .map(|(&a, &b)| Op::apply(a.as_(), b.as_()))
        .collect();
    Column::Number(NumberColumn::Int64(out.into()))
}

fn shift_col_scalar<L, Op>(lhs: &Column, rhs: &Scalar) -> Column
where
    L: Number + AsPrimitive<i64>,
    Op: ShiftOp,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let b = integer_scalar_to_u64(rhs);
    let out: Vec<i64> = l.iter().map(|&a| Op::apply(a.as_(), b)).collect();
    Column::Number(NumberColumn::Int64(out.into()))
}

fn shift_scalar_col<R, Op>(lhs: &Scalar, rhs: &Column) -> Column
where
    R: Number + AsPrimitive<u64>,
    Op: ShiftOp,
{
    let a = integer_scalar_to_i64(lhs);
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let out: Vec<i64> = r.iter().map(|&b| Op::apply(a, b.as_())).collect();
    Column::Number(NumberColumn::Int64(out.into()))
}

fn shift_scalar_scalar<Op: ShiftOp>(lhs: &Scalar, rhs: &Scalar) -> Scalar {
    Scalar::Number(NumberScalar::Int64(Op::apply(
        integer_scalar_to_i64(lhs),
        integer_scalar_to_u64(rhs),
    )))
}

fn register_fused_bitwise<L, R, Op>(
    registry: &mut FunctionRegistry,
    name: &str,
    swapped: bool,
    full_domain: &Arc<dyn ScalarFunctionDomain>,
) where
    L: Number + AsPrimitive<i64>,
    R: Number + AsPrimitive<i64>,
    Op: BitwiseOp,
{
    let (args_type, col_scalar, scalar_col) = if swapped {
        (
            vec![
                DataType::Number(R::data_type()),
                DataType::Number(L::data_type()),
            ],
            bitwise_col_scalar::<R, Op> as fn(&Column, &Scalar) -> Column,
            bitwise_scalar_col::<L, Op> as fn(&Scalar, &Column) -> Column,
        )
    } else {
        (
            vec![
                DataType::Number(L::data_type()),
                DataType::Number(R::data_type()),
            ],
            bitwise_col_scalar::<L, Op> as fn(&Column, &Scalar) -> Column,
            bitwise_scalar_col::<R, Op> as fn(&Scalar, &Column) -> Column,
        )
    };
    let eval = FusedBitwiseEval {
        col_col: bitwise_col_col::<L, R, Op>,
        col_scalar,
        scalar_col,
        scalar_scalar: bitwise_scalar_scalar::<Op>,
        swapped_col_col: swapped,
    };
    registry
        .scalar_builder(name)
        .erased_passthrough_nullable(
            args_type,
            DataType::Number(NumberDataType::Int64),
            Arc::clone(full_domain),
            Box::new(eval),
            Box::new(eval),
        )
        .register();
}

fn register_fused_shift<L, R, Op>(
    registry: &mut FunctionRegistry,
    name: &str,
    full_domain: &Arc<dyn ScalarFunctionDomain>,
) where
    L: Number + AsPrimitive<i64>,
    R: Number + AsPrimitive<u64>,
    Op: ShiftOp,
{
    let eval = FusedBitwiseEval {
        col_col: shift_col_col::<L, R, Op>,
        col_scalar: shift_col_scalar::<L, Op>,
        scalar_col: shift_scalar_col::<R, Op>,
        scalar_scalar: shift_scalar_scalar::<Op>,
        swapped_col_col: false,
    };
    registry
        .scalar_builder(name)
        .erased_passthrough_nullable(
            vec![
                DataType::Number(L::data_type()),
                DataType::Number(R::data_type()),
            ],
            DataType::Number(NumberDataType::Int64),
            Arc::clone(full_domain),
            Box::new(eval),
            Box::new(eval),
        )
        .register();
}

/// Expands all 64 `(L, R)` integer pairs in `ALL_INTEGER_TYPES x ALL_INTEGER_TYPES`
/// order while instantiating `bitwise_col_col` only for the 36 upper-triangle pairs.
macro_rules! register_bitwise_row {
    ($registry:expr, $full_domain:expr, $l:ty; lt: [$($lt:ty),*]; ge: [$($ge:ty),*]) => {
        $(
            register_fused_bitwise::<$lt, $l, BitAndOp>($registry, "bit_and", true, $full_domain);
            register_fused_bitwise::<$lt, $l, BitOrOp>($registry, "bit_or", true, $full_domain);
            register_fused_bitwise::<$lt, $l, BitXorOp>($registry, "bit_xor", true, $full_domain);
        )*
        $(
            register_fused_bitwise::<$l, $ge, BitAndOp>($registry, "bit_and", false, $full_domain);
            register_fused_bitwise::<$l, $ge, BitOrOp>($registry, "bit_or", false, $full_domain);
            register_fused_bitwise::<$l, $ge, BitXorOp>($registry, "bit_xor", false, $full_domain);
        )*
    };
}

pub fn register_binary_arithmetic(registry: &mut FunctionRegistry) {
    let full_domain: Arc<dyn ScalarFunctionDomain> = Arc::new(FunctionDomain::<AnyType>::Full);

    // register bitwise operation : AND/OR/XOR (commutative: compile only 36 L <= R pairs)
    register_bitwise_row!(registry, &full_domain, u8;  lt: []; ge: [u8, u16, u32, u64, i8, i16, i32, i64]);
    register_bitwise_row!(registry, &full_domain, u16; lt: [u8]; ge: [u16, u32, u64, i8, i16, i32, i64]);
    register_bitwise_row!(registry, &full_domain, u32; lt: [u8, u16]; ge: [u32, u64, i8, i16, i32, i64]);
    register_bitwise_row!(registry, &full_domain, u64; lt: [u8, u16, u32]; ge: [u64, i8, i16, i32, i64]);
    register_bitwise_row!(registry, &full_domain, i8;  lt: [u8, u16, u32, u64]; ge: [i8, i16, i32, i64]);
    register_bitwise_row!(registry, &full_domain, i16; lt: [u8, u16, u32, u64, i8]; ge: [i16, i32, i64]);
    register_bitwise_row!(registry, &full_domain, i32; lt: [u8, u16, u32, u64, i8, i16]; ge: [i32, i64]);
    register_bitwise_row!(registry, &full_domain, i64; lt: [u8, u16, u32, u64, i8, i16, i32]; ge: [i64]);

    // register shift operation : shift left/shift right
    for &left in ALL_INTEGER_TYPES {
        for &right in ALL_UNSIGNED_INTEGER_TYPES {
            with_integer_mapped_type!(|L| match left {
                NumberDataType::L => with_integer_mapped_type!(|R| match right {
                    NumberDataType::R => {
                        register_fused_shift::<L, R, ShiftLeftOp>(
                            registry,
                            "bit_shift_left",
                            &full_domain,
                        );
                        register_fused_shift::<L, R, ShiftRightOp>(
                            registry,
                            "bit_shift_right",
                            &full_domain,
                        );
                    }
                    _ => unreachable!(),
                }),
                _ => unreachable!(),
            });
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
    macro_rules! register_cast_pair {
        ($src_ty:ty, $dst_ty:ty, $src_num:expr, $dest_num:expr, $name:expr, $try_name:expr, float_src = $is_float:tt) => {{
            if $src_num.can_lossless_cast_to($dest_num) {
                register_erased_number_cast(
                    registry,
                    $name,
                    $src_num,
                    $dest_num,
                    NumberCastMode::Lossless,
                    false,
                    eval_lossless_cast::<$src_ty, $dst_ty>,
                );
                register_erased_number_cast(
                    registry,
                    $try_name,
                    $src_num,
                    $dest_num,
                    NumberCastMode::Lossless,
                    true,
                    eval_try_lossless_cast::<$src_ty, $dst_ty>,
                );
            } else {
                register_cast_non_lossless!(
                    $src_ty,
                    $dst_ty,
                    $src_num,
                    $dest_num,
                    $name,
                    $try_name,
                    float_src = $is_float
                );
            }
        }};
    }

    macro_rules! register_cast_non_lossless {
        ($src_ty:ty, $dst_ty:ty, $src_num:expr, $dest_num:expr, $name:expr, $try_name:expr, float_src = true) => {{
            if $src_num.need_round_cast_to($dest_num) {
                registry.register_rounding_dependent(|registry| {
                    register_erased_number_cast(
                        registry,
                        $name,
                        $src_num,
                        $dest_num,
                        NumberCastMode::Round,
                        false,
                        eval_round_cast::<$src_ty, $dst_ty>,
                    );
                });
                registry.register_rounding_dependent(|registry| {
                    register_erased_number_cast(
                        registry,
                        $try_name,
                        $src_num,
                        $dest_num,
                        NumberCastMode::Round,
                        true,
                        eval_try_round_cast::<$src_ty, $dst_ty>,
                    );
                });
            } else {
                register_erased_number_cast(
                    registry,
                    $name,
                    $src_num,
                    $dest_num,
                    NumberCastMode::Lossy,
                    false,
                    eval_lossy_cast::<$src_ty, $dst_ty>,
                );
                register_erased_number_cast(
                    registry,
                    $try_name,
                    $src_num,
                    $dest_num,
                    NumberCastMode::Lossy,
                    true,
                    eval_try_lossy_cast::<$src_ty, $dst_ty>,
                );
            }
        }};
        ($src_ty:ty, $dst_ty:ty, $src_num:expr, $dest_num:expr, $name:expr, $try_name:expr, float_src = false) => {{
            debug_assert!(!$src_num.need_round_cast_to($dest_num));
            register_erased_number_cast(
                registry,
                $name,
                $src_num,
                $dest_num,
                NumberCastMode::Lossy,
                false,
                eval_lossy_cast::<$src_ty, $dst_ty>,
            );
            register_erased_number_cast(
                registry,
                $try_name,
                $src_num,
                $dest_num,
                NumberCastMode::Lossy,
                true,
                eval_try_lossy_cast::<$src_ty, $dst_ty>,
            );
        }};
    }

    for dest_type in ALL_NUMERICS_TYPES {
        // each outer loop registers all to_{dest_type}
        // dest_type does not include decimal
        let name = format!("to_{dest_type}").to_lowercase();
        let try_name = format!("try_to_{dest_type}").to_lowercase();
        for src_type in ALL_NUMBER_CLASSES {
            match src_type {
                NumberClass::Float32 => with_number_mapped_type!(|DEST_TYPE| match dest_type {
                    NumberDataType::DEST_TYPE => {
                        let src_num = NumberDataType::Float32;
                        if src_num != *dest_type {
                            register_cast_pair!(
                                F32,
                                DEST_TYPE,
                                src_num,
                                *dest_type,
                                &name,
                                &try_name,
                                float_src = true
                            );
                        }
                    }
                }),
                NumberClass::Float64 => with_number_mapped_type!(|DEST_TYPE| match dest_type {
                    NumberDataType::DEST_TYPE => {
                        let src_num = NumberDataType::Float64;
                        if src_num != *dest_type {
                            register_cast_pair!(
                                F64,
                                DEST_TYPE,
                                src_num,
                                *dest_type,
                                &name,
                                &try_name,
                                float_src = true
                            );
                        }
                    }
                }),
                NumberClass::Decimal128 => {
                    // todo(youngsofun): add decimal try_cast and decimal to int and float
                    if matches!(dest_type, NumberDataType::Float32) {
                        register_decimal_to_float::<F32>(registry);
                    }
                    if matches!(dest_type, NumberDataType::Float64) {
                        register_decimal_to_float::<F64>(registry);
                    }

                    with_number_mapped_type!(|DEST_TYPE| match dest_type {
                        NumberDataType::DEST_TYPE => registry
                            .register_rounding_dependent(register_decimal_to_int::<DEST_TYPE>,),
                    })
                }
                NumberClass::Decimal256 => {
                    // already registered in Decimal128 branch
                }
                _ => with_integer_mapped_type!(|SRC_TYPE| match src_type {
                    NumberClass::SRC_TYPE =>
                        with_number_mapped_type!(|DEST_TYPE| match dest_type {
                            NumberDataType::DEST_TYPE => {
                                let src_num = src_type.get_number_type().unwrap();
                                if src_num != *dest_type {
                                    register_cast_pair!(
                                        SRC_TYPE,
                                        DEST_TYPE,
                                        src_num,
                                        *dest_type,
                                        &name,
                                        &try_name,
                                        float_src = false
                                    );
                                }
                            }
                        }),
                    _ => unreachable!(),
                }),
            }
        }
    }
}
