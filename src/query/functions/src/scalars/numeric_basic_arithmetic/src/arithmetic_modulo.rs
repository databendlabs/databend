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

use std::ops::Rem;

use databend_common_expression::Column;
use databend_common_expression::EvalContext;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::try_vectorize_with_builder_2_arg;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::ReturnType;
use databend_common_expression::types::number::*;
use num_traits::AsPrimitive;
use strength_reduce::StrengthReducedU8;
use strength_reduce::StrengthReducedU16;
use strength_reduce::StrengthReducedU32;
use strength_reduce::StrengthReducedU64;

#[cold]
#[inline(never)]
fn set_mod_zero(ctx: &mut EvalContext, row: usize) {
    ctx.set_error(row, "Division by zero");
}

#[cold]
#[inline(never)]
fn set_mod_zero_all(ctx: &mut EvalContext) {
    ctx.set_all_error("Division by zero");
}

#[cold]
#[inline(never)]
fn set_mod_zero_rows(ctx: &mut EvalContext, len: usize) {
    for row in 0..len {
        ctx.set_error(row, "Division by zero");
    }
}

pub(crate) fn modulo_col_col<L, R, M, O>(
    lhs: &Column,
    rhs: &Column,
    ctx: &mut EvalContext,
) -> Column
where
    L: Number + AsPrimitive<M>,
    R: Number + AsPrimitive<M>,
    M: Number + AsPrimitive<O> + Rem<Output = M> + ModuloValue,
    O: Number,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let mut out = Vec::with_capacity(l.len());
    for (row, (&a, &b)) in l.iter().zip(r.iter()).enumerate() {
        let bv: M = b.as_();
        if std::intrinsics::unlikely(bv == M::default()) {
            out.push(O::default());
            set_mod_zero(ctx, row);
            continue;
        }
        let av: M = a.as_();
        if std::intrinsics::unlikely(M::is_signed_min_modulo_minus_one(av, bv)) {
            out.push(O::default());
            continue;
        }
        out.push((av % bv).as_());
    }
    NumberType::<O>::upcast_column(out.into())
}

pub(crate) fn modulo_col_scalar<L, M, O>(
    lhs: &Column,
    rhs: &Scalar,
    ctx: &mut EvalContext,
) -> Column
where
    L: Number + AsPrimitive<M>,
    M: Number + AsPrimitive<O> + Rem<Output = M> + ModuloScalarKernel<L, O> + ModuloValue,
    O: Number,
    u8: AsPrimitive<M>,
    u16: AsPrimitive<M>,
    u32: AsPrimitive<M>,
    u64: AsPrimitive<M>,
    i8: AsPrimitive<M>,
    i16: AsPrimitive<M>,
    i32: AsPrimitive<M>,
    i64: AsPrimitive<M>,
    F32: AsPrimitive<M>,
    F64: AsPrimitive<M>,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let bv = crate::numeric_basic_arithmetic::scalar_as::<M>(rhs);
    let col = <M as ModuloScalarKernel<L, O>>::rem_col_scalar(l.as_slice(), bv, ctx);
    NumberType::<O>::upcast_column(col)
}

pub(crate) fn modulo_scalar_col<R, M, O>(
    lhs: &Scalar,
    rhs: &Column,
    ctx: &mut EvalContext,
) -> Column
where
    R: Number + AsPrimitive<M>,
    M: Number + AsPrimitive<O> + Rem<Output = M> + ModuloValue,
    O: Number,
    u8: AsPrimitive<M>,
    u16: AsPrimitive<M>,
    u32: AsPrimitive<M>,
    u64: AsPrimitive<M>,
    i8: AsPrimitive<M>,
    i16: AsPrimitive<M>,
    i32: AsPrimitive<M>,
    i64: AsPrimitive<M>,
    F32: AsPrimitive<M>,
    F64: AsPrimitive<M>,
{
    let av = crate::numeric_basic_arithmetic::scalar_as::<M>(lhs);
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let mut out = Vec::with_capacity(r.len());
    for (row, &b) in r.iter().enumerate() {
        let bv: M = b.as_();
        if std::intrinsics::unlikely(bv == M::default()) {
            out.push(O::default());
            set_mod_zero(ctx, row);
            continue;
        }
        if std::intrinsics::unlikely(M::is_signed_min_modulo_minus_one(av, bv)) {
            out.push(O::default());
            continue;
        }
        out.push((av % bv).as_());
    }
    NumberType::<O>::upcast_column(out.into())
}

pub(crate) fn modulo_scalar_scalar<M, O>(
    lhs: &Scalar,
    rhs: &Scalar,
    ctx: &mut EvalContext,
) -> Scalar
where
    M: Number + AsPrimitive<O> + Rem<Output = M> + ModuloValue,
    O: Number,
    u8: AsPrimitive<M>,
    u16: AsPrimitive<M>,
    u32: AsPrimitive<M>,
    u64: AsPrimitive<M>,
    i8: AsPrimitive<M>,
    i16: AsPrimitive<M>,
    i32: AsPrimitive<M>,
    i64: AsPrimitive<M>,
    F32: AsPrimitive<M>,
    F64: AsPrimitive<M>,
{
    let bv = crate::numeric_basic_arithmetic::scalar_as::<M>(rhs);
    if std::intrinsics::unlikely(bv == M::default()) {
        set_mod_zero_all(ctx);
        return Scalar::Number(O::upcast_scalar(O::default()));
    }
    let av = crate::numeric_basic_arithmetic::scalar_as::<M>(lhs);
    let res = if std::intrinsics::unlikely(M::is_signed_min_modulo_minus_one(av, bv)) {
        O::default()
    } else {
        (av % bv).as_()
    };
    Scalar::Number(O::upcast_scalar(res))
}

pub trait ModuloScalarKernel<L: Number, O: Number>: Number {
    fn rem_col_scalar(
        left: &[L],
        other: Self,
        ctx: &mut EvalContext,
    ) -> Buffer<O>
    where
        L: AsPrimitive<Self>,
        Self: AsPrimitive<O> + Rem<Output = Self> + ModuloValue,
    {
        if std::intrinsics::unlikely(other == Self::default()) {
            set_mod_zero_rows(ctx, left.len());
            return vec![O::default(); left.len()].into();
        }
        if std::intrinsics::unlikely(Self::is_signed_minus_one(other)) {
            return vec![O::default(); left.len()].into();
        }
        left.iter().map(|&a| (a.as_() % other).as_()).collect()
    }
}

pub fn vectorize_modulo<L, R, M, O>()
-> impl Fn(Value<NumberType<L>>, Value<NumberType<R>>, &mut EvalContext) -> Value<NumberType<O>> + Copy
where
    L: Number + AsPrimitive<M>,
    R: Number + AsPrimitive<M>,
    M: Number + AsPrimitive<O> + Rem<Output = M> + RemScalar<L, R, O> + ModuloValue,
    O: Number,
{
    move |arg1, arg2, ctx| match (arg1, arg2) {
        // A constant divisor is checked once and strength-reduced.
        (Value::Column(lhs), Value::Scalar(rhs)) => {
            <M as RemScalar<L, R, O>>::rem_scalar(lhs.iter(), &rhs, ctx)
        }
        (arg1, arg2) => {
            try_vectorize_with_builder_2_arg::<NumberType<L>, NumberType<R>, NumberType<O>, _>(
                |lhs, rhs, builder, _| push_modulo_result::<L, R, M, O>(&lhs, &rhs, builder),
            )(arg1, arg2, ctx)
        }
    }
}

fn push_modulo_result<L, R, M, O>(lhs: &L, rhs: &R, output: &mut Vec<O>) -> Result<(), &'static str>
where
    L: Number + AsPrimitive<M>,
    R: Number + AsPrimitive<M>,
    M: Number + AsPrimitive<O> + Rem<Output = M> + ModuloValue,
    O: Number,
{
    if std::intrinsics::unlikely(*rhs == R::default()) {
        output.push(O::default());
        return Err("Division by zero");
    }

    let rhs: M = rhs.as_();
    let lhs: M = lhs.as_();
    if std::intrinsics::unlikely(M::is_signed_min_modulo_minus_one(lhs, rhs)) {
        // Mathematically MIN % -1 is 0. Rust must guard this case before
        // lowering to LLVM because the machine signed remainder instruction has
        // undefined behavior here, so spell out the value instead of letting the
        // generated code panic.
        output.push(O::default());
        return Ok(());
    }

    output.push((lhs % rhs).as_());
    Ok(())
}

pub trait ModuloValue: Number {
    fn is_signed_min_modulo_minus_one(_lhs: Self, _rhs: Self) -> bool {
        false
    }

    fn is_signed_minus_one(_rhs: Self) -> bool {
        false
    }
}

pub trait RemScalar<L: Number, R: Number, O: Number>: Number {
    fn rem_scalar<'a>(
        left: impl ExactSizeIterator<Item = &'a L>,
        other: &R,
        ctx: &mut EvalContext,
    ) -> Value<NumberType<O>>
    where
        L: 'a + AsPrimitive<Self>,
        R: AsPrimitive<Self>,
        Self: AsPrimitive<O> + Rem<Output = Self> + ModuloValue,
    {
        let mut builder = Vec::with_capacity(left.len());
        for (row, lhs) in left.enumerate() {
            if let Err(err) = push_modulo_result::<L, R, Self, O>(lhs, other, &mut builder) {
                ctx.set_error(row, err);
            }
        }
        Value::Column(builder.into())
    }
}

macro_rules! impl_rem_scalar {
    ($t: ident, $strength_reduce: ident) => {
        impl ModuloValue for $t {}

        impl<L, O> ModuloScalarKernel<L, O> for $t
        where
            L: Number + AsPrimitive<$t>,
            $t: AsPrimitive<O>,
            O: Number,
        {
            fn rem_col_scalar(
                left: &[L],
                other: Self,
                ctx: &mut EvalContext,
            ) -> Buffer<O> {
                if other == 0 {
                    set_mod_zero_all(ctx);
                    return vec![O::default(); left.len()].into();
                }
                let reduced_rem = $strength_reduce::new(other);
                left.iter().map(|&v| (v.as_() % reduced_rem).as_()).collect()
            }
        }

        impl<L, R, O> RemScalar<L, R, O> for $t
        where
            L: Number + AsPrimitive<$t>,
            R: Number + AsPrimitive<$t>,
            $t: AsPrimitive<O>,
            O: Number,
        {
            fn rem_scalar<'a>(
                left: impl ExactSizeIterator<Item = &'a L>,
                other: &R,
                ctx: &mut EvalContext,
            ) -> Value<NumberType<O>>
            where
                L: 'a,
            {
                if *other == R::default() {
                    ctx.set_all_error("Division by zero");
                    return Value::Column(vec![O::default(); left.len()].into());
                }
                let other: $t = other.as_();
                let reduced_rem = $strength_reduce::new(other);
                let iter = left.map(|v| (v.as_() % reduced_rem).as_());
                let col = NumberType::<O>::column_from_iter(iter, &[]);
                Value::Column(col)
            }
        }
    };
}

impl_rem_scalar!(u8, StrengthReducedU8);
impl_rem_scalar!(u16, StrengthReducedU16);
impl_rem_scalar!(u32, StrengthReducedU32);
impl_rem_scalar!(u64, StrengthReducedU64);

impl<L: Number, O: Number> ModuloScalarKernel<L, O> for i8 {}
impl<L: Number, O: Number> ModuloScalarKernel<L, O> for i16 {}
impl<L: Number, O: Number> ModuloScalarKernel<L, O> for i32 {}
impl<L: Number, O: Number> ModuloScalarKernel<L, O> for i64 {}
impl<L: Number, O: Number> ModuloScalarKernel<L, O> for F32 {}
impl<L: Number, O: Number> ModuloScalarKernel<L, O> for F64 {}

impl<L: Number, R: Number, O: Number> RemScalar<L, R, O> for i8 {}
impl<L: Number, R: Number, O: Number> RemScalar<L, R, O> for i16 {}
impl<L: Number, R: Number, O: Number> RemScalar<L, R, O> for i32 {}
impl<L: Number, R: Number, O: Number> RemScalar<L, R, O> for i64 {}
impl<L: Number, R: Number, O: Number> RemScalar<L, R, O> for F32 {}
impl<L: Number, R: Number, O: Number> RemScalar<L, R, O> for F64 {}

macro_rules! impl_default_modulo_value {
    ($($t: ident),*) => {
        $(impl ModuloValue for $t {})*
    };
}

impl_default_modulo_value!(F32, F64);

macro_rules! impl_signed_modulo_value {
    ($($t: ident),*) => {
        $(impl ModuloValue for $t {
            fn is_signed_min_modulo_minus_one(lhs: Self, rhs: Self) -> bool {
                lhs == <$t>::MIN && rhs == -1
            }

            fn is_signed_minus_one(rhs: Self) -> bool {
                rhs == -1
            }
        })*
    };
}

impl_signed_modulo_value!(i8, i16, i32, i64);
