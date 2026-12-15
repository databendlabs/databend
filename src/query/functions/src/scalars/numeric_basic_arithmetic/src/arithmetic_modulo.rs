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

use databend_common_expression::EvalContext;
use databend_common_expression::Value;
use databend_common_expression::try_vectorize_with_builder_2_arg;
use databend_common_expression::types::ReturnType;
use databend_common_expression::types::number::*;
use num_traits::AsPrimitive;
use strength_reduce::StrengthReducedU8;
use strength_reduce::StrengthReducedU16;
use strength_reduce::StrengthReducedU32;
use strength_reduce::StrengthReducedU64;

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
        })*
    };
}

impl_signed_modulo_value!(i8, i16, i32, i64);
