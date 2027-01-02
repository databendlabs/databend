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

use std::ops::Add;
use std::ops::Mul;
use std::ops::Rem;
use std::ops::Sub;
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
use databend_common_expression::Value;
use databend_common_expression::arithmetics_type::ResultTypeOfBinary;
use databend_common_expression::arithmetics_type::ResultTypeOfUnary;
use databend_common_expression::function_stat::ScalarFunctionStat;
use databend_common_expression::stat_distribution::ArgStat;
use databend_common_expression::stat_distribution::NdvEstimate;
use databend_common_expression::stat_distribution::OwnedDistribution;
use databend_common_expression::stat_distribution::ReturnStat;
use databend_common_expression::stat_distribution::StatArgs;
use databend_common_expression::types::ALL_FLOAT_TYPES;
use databend_common_expression::types::ALL_INTEGER_TYPES;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::F32;
use databend_common_expression::types::F64;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::Number;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberDomain;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::NumberType;
use databend_common_expression::types::SimpleDomain;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::types::number::Buffer;
use databend_common_expression::vectorize_2_arg;
use databend_common_expression::vectorize_with_builder_2_arg;
use databend_common_expression::with_float_mapped_type;
use databend_common_expression::with_integer_mapped_type;
use databend_common_expression::with_number_mapped_type;
use num_traits::AsPrimitive;

use crate::arithmetic_modulo::ModuloScalarKernel;
use crate::arithmetic_modulo::ModuloValue;
use crate::arithmetic_modulo::modulo_col_col;
use crate::arithmetic_modulo::modulo_col_scalar;
use crate::arithmetic_modulo::modulo_scalar_col;
use crate::arithmetic_modulo::modulo_scalar_scalar;

type AddMulResult<L, R> = <(L, R) as ResultTypeOfBinary>::AddMul;
type MinusResult<L, R> = <(L, R) as ResultTypeOfBinary>::Minus;
type IntDivResult<L, R> = <(L, R) as ResultTypeOfBinary>::IntDiv;
type ModuloResult<L, R> = <(L, R) as ResultTypeOfBinary>::Modulo;
type LeastSuperResult<L, R> = <(L, R) as ResultTypeOfBinary>::LeastSuper;

/// Canonical ordering of numeric types used to fold commutative binary kernels
/// (`L + R` / `L * R`) to the upper triangle `rank(L) <= rank(R)`.
pub fn number_type_rank(ty: NumberDataType) -> u8 {
    match ty {
        NumberDataType::UInt8 => 0,
        NumberDataType::UInt16 => 1,
        NumberDataType::UInt32 => 2,
        NumberDataType::UInt64 => 3,
        NumberDataType::Int8 => 4,
        NumberDataType::Int16 => 5,
        NumberDataType::Int32 => 6,
        NumberDataType::Int64 => 7,
        NumberDataType::Float32 => 8,
        NumberDataType::Float64 => 9,
    }
}

/// Shared non-generic outer executor for binary numeric operations:
/// dynamic dispatch happens once per batch outside the fused inner loop,
/// scalars are pre-cast once outside the loop, and commutative column/column
/// kernels canonicalize `(L, R)` by swapping references before dispatch.
#[derive(Clone, Copy)]
struct FusedNumericBinaryEval {
    col_col: fn(&Column, &Column, &mut EvalContext) -> Column,
    col_scalar: fn(&Column, &Scalar, &mut EvalContext) -> Column,
    scalar_col: fn(&Scalar, &Column, &mut EvalContext) -> Column,
    scalar_scalar: fn(&Scalar, &Scalar, &mut EvalContext) -> Scalar,
    swapped_col_col: bool,
}

impl ScalarFunction for FusedNumericBinaryEval {
    fn eval(&self, args: &[Value<AnyType>], ctx: &mut EvalContext) -> Value<AnyType> {
        match (&args[0], &args[1]) {
            (Value::Column(l), Value::Column(r)) => {
                let (l, r) = if self.swapped_col_col { (r, l) } else { (l, r) };
                Value::Column((self.col_col)(l, r, ctx))
            }
            (Value::Column(l), Value::Scalar(r)) => Value::Column((self.col_scalar)(l, r, ctx)),
            (Value::Scalar(l), Value::Column(r)) => Value::Column((self.scalar_col)(l, r, ctx)),
            (Value::Scalar(l), Value::Scalar(r)) => Value::Scalar((self.scalar_scalar)(l, r, ctx)),
        }
    }
}

#[inline]
pub(crate) fn scalar_as<O>(scalar: &Scalar) -> O
where
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
    O: Copy + 'static,
{
    let Scalar::Number(num) = scalar else {
        unreachable!("numeric arithmetic expects numeric scalar, got {scalar:?}")
    };
    match *num {
        NumberScalar::UInt8(v) => v.as_(),
        NumberScalar::UInt16(v) => v.as_(),
        NumberScalar::UInt32(v) => v.as_(),
        NumberScalar::UInt64(v) => v.as_(),
        NumberScalar::Int8(v) => v.as_(),
        NumberScalar::Int16(v) => v.as_(),
        NumberScalar::Int32(v) => v.as_(),
        NumberScalar::Int64(v) => v.as_(),
        NumberScalar::Float32(v) => v.as_(),
        NumberScalar::Float64(v) => v.as_(),
    }
}

fn number_domain_as<O>(domain: &NumberDomain) -> (O, O)
where
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
    O: Copy + 'static,
{
    match domain {
        NumberDomain::UInt8(d) => (d.min.as_(), d.max.as_()),
        NumberDomain::UInt16(d) => (d.min.as_(), d.max.as_()),
        NumberDomain::UInt32(d) => (d.min.as_(), d.max.as_()),
        NumberDomain::UInt64(d) => (d.min.as_(), d.max.as_()),
        NumberDomain::Int8(d) => (d.min.as_(), d.max.as_()),
        NumberDomain::Int16(d) => (d.min.as_(), d.max.as_()),
        NumberDomain::Int32(d) => (d.min.as_(), d.max.as_()),
        NumberDomain::Int64(d) => (d.min.as_(), d.max.as_()),
        NumberDomain::Float32(d) => (d.min.as_(), d.max.as_()),
        NumberDomain::Float64(d) => (d.min.as_(), d.max.as_()),
    }
}

fn cast_number_domain<O: num_traits::NumCast>(domain: &NumberDomain) -> Option<(O, O)> {
    match domain {
        NumberDomain::UInt8(d) => Some((
            num_traits::cast::cast(d.min)?,
            num_traits::cast::cast(d.max)?,
        )),
        NumberDomain::UInt16(d) => Some((
            num_traits::cast::cast(d.min)?,
            num_traits::cast::cast(d.max)?,
        )),
        NumberDomain::UInt32(d) => Some((
            num_traits::cast::cast(d.min)?,
            num_traits::cast::cast(d.max)?,
        )),
        NumberDomain::UInt64(d) => Some((
            num_traits::cast::cast(d.min)?,
            num_traits::cast::cast(d.max)?,
        )),
        NumberDomain::Int8(d) => Some((
            num_traits::cast::cast(d.min)?,
            num_traits::cast::cast(d.max)?,
        )),
        NumberDomain::Int16(d) => Some((
            num_traits::cast::cast(d.min)?,
            num_traits::cast::cast(d.max)?,
        )),
        NumberDomain::Int32(d) => Some((
            num_traits::cast::cast(d.min)?,
            num_traits::cast::cast(d.max)?,
        )),
        NumberDomain::Int64(d) => Some((
            num_traits::cast::cast(d.min)?,
            num_traits::cast::cast(d.max)?,
        )),
        NumberDomain::Float32(d) => Some((
            num_traits::cast::cast(d.min)?,
            num_traits::cast::cast(d.max)?,
        )),
        NumberDomain::Float64(d) => Some((
            num_traits::cast::cast(d.min)?,
            num_traits::cast::cast(d.max)?,
        )),
    }
}

fn number_domain_contains_zero(domain: &NumberDomain) -> bool {
    match domain {
        NumberDomain::UInt8(d) => d.min == 0,
        NumberDomain::UInt16(d) => d.min == 0,
        NumberDomain::UInt32(d) => d.min == 0,
        NumberDomain::UInt64(d) => d.min == 0,
        NumberDomain::Int8(d) => d.min <= 0 && d.max >= 0,
        NumberDomain::Int16(d) => d.min <= 0 && d.max >= 0,
        NumberDomain::Int32(d) => d.min <= 0 && d.max >= 0,
        NumberDomain::Int64(d) => d.min <= 0 && d.max >= 0,
        NumberDomain::Float32(d) => d.min <= F32::default() && d.max >= F32::default(),
        NumberDomain::Float64(d) => d.min <= F64::default() && d.max >= F64::default(),
    }
}

fn number_scalar_singleton_domain(scalar: &NumberScalar) -> NumberDomain {
    match *scalar {
        NumberScalar::UInt8(v) => NumberDomain::UInt8(SimpleDomain { min: v, max: v }),
        NumberScalar::UInt16(v) => NumberDomain::UInt16(SimpleDomain { min: v, max: v }),
        NumberScalar::UInt32(v) => NumberDomain::UInt32(SimpleDomain { min: v, max: v }),
        NumberScalar::UInt64(v) => NumberDomain::UInt64(SimpleDomain { min: v, max: v }),
        NumberScalar::Int8(v) => NumberDomain::Int8(SimpleDomain { min: v, max: v }),
        NumberScalar::Int16(v) => NumberDomain::Int16(SimpleDomain { min: v, max: v }),
        NumberScalar::Int32(v) => NumberDomain::Int32(SimpleDomain { min: v, max: v }),
        NumberScalar::Int64(v) => NumberDomain::Int64(SimpleDomain { min: v, max: v }),
        NumberScalar::Float32(v) => NumberDomain::Float32(SimpleDomain { min: v, max: v }),
        NumberScalar::Float64(v) => NumberDomain::Float64(SimpleDomain { min: v, max: v }),
    }
}

fn number_scalar_is_zero(scalar: &NumberScalar) -> bool {
    match *scalar {
        NumberScalar::UInt8(v) => v == 0,
        NumberScalar::UInt16(v) => v == 0,
        NumberScalar::UInt32(v) => v == 0,
        NumberScalar::UInt64(v) => v == 0,
        NumberScalar::Int8(v) => v == 0,
        NumberScalar::Int16(v) => v == 0,
        NumberScalar::Int32(v) => v == 0,
        NumberScalar::Int64(v) => v == 0,
        NumberScalar::Float32(v) => v == F32::default(),
        NumberScalar::Float64(v) => v == F64::default(),
    }
}

fn number_to_i128<N: Number>(value: N) -> Option<i128> {
    let scalar = N::upcast_scalar(value);
    match scalar {
        NumberScalar::UInt8(value) => Some(value.into()),
        NumberScalar::UInt16(value) => Some(value.into()),
        NumberScalar::UInt32(value) => Some(value.into()),
        NumberScalar::UInt64(value) => Some(value.into()),
        NumberScalar::Int8(value) => Some(value.into()),
        NumberScalar::Int16(value) => Some(value.into()),
        NumberScalar::Int32(value) => Some(value.into()),
        NumberScalar::Int64(value) => Some(value.into()),
        NumberScalar::Float32(_) | NumberScalar::Float64(_) => None,
    }
}

fn number_is_nan<N: Number>(value: N) -> bool {
    match N::upcast_scalar(value) {
        NumberScalar::Float32(value) => value.is_nan(),
        NumberScalar::Float64(value) => value.is_nan(),
        _ => false,
    }
}

fn number_is_finite<N: Number>(value: N) -> bool {
    match N::upcast_scalar(value) {
        NumberScalar::Float32(value) => value.is_finite(),
        NumberScalar::Float64(value) => value.is_finite(),
        _ => true,
    }
}

/// The domain `[min, max]` of the sum, difference or product of two numbers, computed from
/// `bounds`, the bounds of their domains.
///
/// With a bound that is not finite the result is not within the results of the bounds:
/// `inf - inf` and `0 * inf` are NaN, the greatest float, and a domain whose max is NaN (NaN
/// sorts last) holds any float. The domain is then full.
fn domain_or_full<N: Number>(bounds: [N; 4], min: N, max: N) -> FunctionDomain<AnyType> {
    if number_is_nan(min) || number_is_nan(max) || !bounds.into_iter().all(number_is_finite) {
        FunctionDomain::Full
    } else {
        FunctionDomain::Domain(NumberType::<N>::upcast_domain(SimpleDomain { min, max }))
    }
}

#[derive(Clone, Copy)]
enum ArithDomainOp {
    Plus,
    Minus,
    Multiply,
}

#[derive(Clone, Copy)]
struct NumericArithDomain {
    op: ArithDomainOp,
    out: NumberDataType,
}

impl ScalarFunctionDomain for NumericArithDomain {
    fn domain_eval(&self, _ctx: &FunctionContext, domains: &[Domain]) -> FunctionDomain<AnyType> {
        let (Domain::Number(lhs), Domain::Number(rhs)) = (&domains[0], &domains[1]) else {
            return FunctionDomain::Full;
        };
        with_number_mapped_type!(|O| match self.out {
            NumberDataType::O => eval_arith_domain_typed::<O>(self.op, lhs, rhs),
        })
    }
}

fn eval_arith_domain_typed<O: Number + ResultTypeOfUnary>(
    op: ArithDomainOp,
    lhs: &NumberDomain,
    rhs: &NumberDomain,
) -> FunctionDomain<AnyType> {
    (|| {
        let (ln, lm) = cast_number_domain::<O>(lhs)?;
        let (rn, rm) = cast_number_domain::<O>(rhs)?;
        match op {
            ArithDomainOp::Plus => Some(domain_or_full(
                [ln, lm, rn, rm],
                ln.checked_add(rn)?,
                lm.checked_add(rm)?,
            )),
            ArithDomainOp::Minus => Some(domain_or_full(
                [ln, lm, rn, rm],
                ln.checked_sub(rm)?,
                lm.checked_sub(rn)?,
            )),
            ArithDomainOp::Multiply => {
                let x = lm.checked_mul(rm)?;
                let y = lm.checked_mul(rn)?;
                let m = ln.checked_mul(rm)?;
                let n = ln.checked_mul(rn)?;
                Some(domain_or_full(
                    [ln, lm, rn, rm],
                    x.min(y).min(m).min(n),
                    x.max(y).max(m).max(n),
                ))
            }
        }
    })()
    .unwrap_or(FunctionDomain::Full)
}

#[derive(Clone, Copy)]
struct PlusStat {
    out: NumberDataType,
}

impl ScalarFunctionStat for PlusStat {
    fn stat_eval(
        &self,
        _ctx: &FunctionContext,
        stat_args: StatArgs<'_>,
    ) -> Result<Option<ReturnStat>, String> {
        if let Some(value) = stat_args.args[0].domain.as_singleton() {
            return derive_plus_with_const_erased(self.out, &value, &stat_args.args[1]);
        }
        if let Some(value) = stat_args.args[1].domain.as_singleton() {
            return derive_plus_with_const_erased(self.out, &value, &stat_args.args[0]);
        }
        Ok(None)
    }
}

fn derive_plus_with_const_erased(
    out: NumberDataType,
    cnst: &Scalar,
    stat: &ArgStat,
) -> Result<Option<ReturnStat>, String> {
    if cnst.is_null() {
        return Ok(None);
    }
    with_number_mapped_type!(|R| match out {
        NumberDataType::R => derive_plus_with_const_typed::<R>(cnst, stat),
    })
}

fn derive_plus_with_const_typed<R>(
    cnst: &Scalar,
    stat: &ArgStat,
) -> Result<Option<ReturnStat>, String>
where
    R: Number + ResultTypeOfUnary + Add<Output = R>,
    u8: AsPrimitive<R>,
    u16: AsPrimitive<R>,
    u32: AsPrimitive<R>,
    u64: AsPrimitive<R>,
    i8: AsPrimitive<R>,
    i16: AsPrimitive<R>,
    i32: AsPrimitive<R>,
    i64: AsPrimitive<R>,
    F32: AsPrimitive<R>,
    F64: AsPrimitive<R>,
{
    if !matches!(cnst, Scalar::Number(_)) {
        return Err(format!("expected numeric scalar, got {cnst:?}"));
    }
    let cnst: R = scalar_as(cnst);

    match &stat.domain {
        Domain::Nullable(NullableDomain { has_null, value }) => Ok(try {
            let value = match value {
                Some(inner) => {
                    let Domain::Number(num) = inner.as_ref() else {
                        return Err(format!("expected numeric domain, got {inner:?}"));
                    };
                    let (min, max) = number_domain_as::<R>(num);
                    Some(Box::new(SimpleDomain {
                        min: min.checked_add(cnst)?,
                        max: max.checked_add(cnst)?,
                    }))
                }
                None => None,
            };
            ReturnStat {
                domain: NullableType::<NumberType<R>>::upcast_domain(NullableDomain {
                    has_null: *has_null,
                    value,
                }),
                ndv: stat.ndv,
                null_count: stat.null_count,
                distribution: OwnedDistribution::Unknown,
            }
        }),
        Domain::Number(num) => {
            let (min, max) = number_domain_as::<R>(num);
            Ok(try {
                ReturnStat {
                    domain: NumberType::<R>::upcast_domain(SimpleDomain {
                        min: min.checked_add(cnst)?,
                        max: max.checked_add(cnst)?,
                    }),
                    ndv: stat.ndv,
                    null_count: stat.null_count,
                    distribution: OwnedDistribution::Unknown,
                }
            })
        }
        other => Err(format!("expected numeric domain, got {other:?}")),
    }
}

#[derive(Clone, Copy)]
struct ModuloDomain {
    calc: NumberDataType,
    out: NumberDataType,
}

impl ScalarFunctionDomain for ModuloDomain {
    fn domain_eval(&self, _ctx: &FunctionContext, domains: &[Domain]) -> FunctionDomain<AnyType> {
        let (Domain::Number(lhs), Domain::Number(rhs)) = (&domains[0], &domains[1]) else {
            return FunctionDomain::MayThrow;
        };
        eval_modulo_domain_erased(self.calc, self.out, lhs, rhs)
    }
}

fn eval_modulo_domain_erased(
    calc: NumberDataType,
    out: NumberDataType,
    lhs: &NumberDomain,
    rhs: &NumberDomain,
) -> FunctionDomain<AnyType> {
    if number_domain_contains_zero(rhs) {
        return FunctionDomain::MayThrow;
    }
    if calc.is_float() || out.is_float() {
        return FunctionDomain::Full;
    }

    let (lhs_min, lhs_max, rhs_min, rhs_max) = with_integer_mapped_type!(|M| match calc {
        NumberDataType::M => {
            let (Some((ln, lm)), Some((rn, rm))) =
                (cast_number_domain::<M>(lhs), cast_number_domain::<M>(rhs))
            else {
                return FunctionDomain::Full;
            };
            let (Some(ln), Some(lm), Some(rn), Some(rm)) = (
                number_to_i128(ln),
                number_to_i128(lm),
                number_to_i128(rn),
                number_to_i128(rm),
            ) else {
                return FunctionDomain::Full;
            };
            (ln, lm, rn, rm)
        }
        _ => return FunctionDomain::Full,
    });

    // Compute abs through unsigned space so signed minimum values widen safely.
    let max_abs_rhs = rhs_min.unsigned_abs().max(rhs_max.unsigned_abs());
    let Some(max_abs_remainder) = max_abs_rhs
        .checked_sub(1)
        .and_then(|value| i128::try_from(value).ok())
    else {
        return FunctionDomain::Full;
    };
    // The remainder keeps the dividend sign and cannot exceed either bound.
    let min = lhs_min.min(0).max(-max_abs_remainder);
    let max = lhs_max.max(0).min(max_abs_remainder);

    with_integer_mapped_type!(|O| match out {
        NumberDataType::O => {
            let (Some(min), Some(max)): (Option<O>, Option<O>) =
                (num_traits::cast::cast(min), num_traits::cast::cast(max))
            else {
                return FunctionDomain::Full;
            };
            FunctionDomain::Domain(NumberType::<O>::upcast_domain(SimpleDomain { min, max }))
        }
        _ => FunctionDomain::Full,
    })
}

fn normalize_number_domain(domain: FunctionDomain<AnyType>, out: NumberDataType) -> Option<Domain> {
    match domain {
        FunctionDomain::MayThrow | FunctionDomain::MayThrowDomain(_) => None,
        FunctionDomain::Full => Some(with_number_mapped_type!(|O| match out {
            NumberDataType::O => NumberType::<O>::upcast_domain(NumberType::<O>::full_domain()),
        })),
        FunctionDomain::Domain(domain) => Some(domain),
    }
}

#[derive(Clone, Copy)]
struct ModuloStat {
    calc: NumberDataType,
    out: NumberDataType,
}

impl ScalarFunctionStat for ModuloStat {
    fn stat_eval(
        &self,
        _ctx: &FunctionContext,
        stat_args: StatArgs<'_>,
    ) -> Result<Option<ReturnStat>, String> {
        let Some(rhs) = stat_args.args[1].domain.as_singleton() else {
            return Ok(None);
        };
        if rhs.is_null() {
            return Ok(None);
        }
        if self.calc.is_float() || self.out.is_float() {
            return Ok(None);
        }
        let Scalar::Number(rhs_num) = rhs else {
            return Err(format!("expected numeric scalar, got {rhs:?}"));
        };
        if rhs_num.data_type().is_float() || number_scalar_is_zero(&rhs_num) {
            return Ok(None);
        }
        let rhs_domain = number_scalar_singleton_domain(&rhs_num);
        let lhs = &stat_args.args[0];

        match &lhs.domain {
            Domain::Nullable(NullableDomain { has_null, value }) => Ok(Some(match value {
                Some(inner) => {
                    let Domain::Number(lhs_num) = inner.as_ref() else {
                        return Err(format!("expected numeric domain, got {inner:?}"));
                    };
                    let Some(domain) = normalize_number_domain(
                        eval_modulo_domain_erased(self.calc, self.out, lhs_num, &rhs_domain),
                        self.out,
                    ) else {
                        return Ok(None);
                    };
                    let Some(ndv_upper) = domain.finite_cardinality_upper() else {
                        return Ok(None);
                    };
                    ReturnStat {
                        domain: Domain::Nullable(NullableDomain {
                            has_null: *has_null,
                            value: Some(Box::new(domain)),
                        }),
                        ndv: lhs.ndv.reduce(ndv_upper as f64),
                        null_count: lhs.null_count,
                        distribution: OwnedDistribution::Unknown,
                    }
                }
                None => ReturnStat {
                    domain: Domain::Nullable(NullableDomain {
                        has_null: true,
                        value: None,
                    }),
                    ndv: NdvEstimate::exact(0.0),
                    null_count: lhs.null_count,
                    distribution: OwnedDistribution::Unknown,
                },
            })),
            Domain::Number(lhs_num) => {
                let Some(output_domain) = normalize_number_domain(
                    eval_modulo_domain_erased(self.calc, self.out, lhs_num, &rhs_domain),
                    self.out,
                ) else {
                    return Ok(None);
                };
                let Some(ndv_upper) = output_domain.finite_cardinality_upper() else {
                    return Ok(None);
                };
                Ok(Some(ReturnStat {
                    domain: output_domain,
                    ndv: lhs.ndv.reduce(ndv_upper as f64),
                    null_count: lhs.null_count,
                    distribution: OwnedDistribution::Unknown,
                }))
            }
            other => Err(format!("expected numeric domain, got {other:?}")),
        }
    }
}

// --- Fused minimal inner kernels (static dispatch inside the loop) ---

fn col_col_add<L, R, O>(lhs: &Column, rhs: &Column, _ctx: &mut EvalContext) -> Column
where
    L: Number + AsPrimitive<O>,
    R: Number + AsPrimitive<O>,
    O: Number + Add<Output = O>,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let out: Buffer<O> = l
        .iter()
        .zip(r.iter())
        .map(|(&a, &b)| a.as_() + b.as_())
        .collect();
    NumberType::<O>::upcast_column(out)
}

fn col_scalar_add<L, O>(lhs: &Column, rhs: &Scalar, _ctx: &mut EvalContext) -> Column
where
    L: Number + AsPrimitive<O>,
    O: Number + Add<Output = O>,
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let b: O = scalar_as(rhs);
    let out: Buffer<O> = l.iter().map(|&a| a.as_() + b).collect();
    NumberType::<O>::upcast_column(out)
}

fn scalar_col_add<R, O>(lhs: &Scalar, rhs: &Column, ctx: &mut EvalContext) -> Column
where
    R: Number + AsPrimitive<O>,
    O: Number + Add<Output = O>,
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
{
    col_scalar_add::<R, O>(rhs, lhs, ctx)
}

fn scalar_scalar_add<O>(lhs: &Scalar, rhs: &Scalar, _ctx: &mut EvalContext) -> Scalar
where
    O: Number + Add<Output = O>,
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
{
    Scalar::Number(O::upcast_scalar(scalar_as::<O>(lhs) + scalar_as::<O>(rhs)))
}

fn col_col_sub<L, R, O>(lhs: &Column, rhs: &Column, _ctx: &mut EvalContext) -> Column
where
    L: Number + AsPrimitive<O>,
    R: Number + AsPrimitive<O>,
    O: Number + Sub<Output = O>,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let out: Buffer<O> = l
        .iter()
        .zip(r.iter())
        .map(|(&a, &b)| a.as_() - b.as_())
        .collect();
    NumberType::<O>::upcast_column(out)
}

fn col_scalar_sub<L, O>(lhs: &Column, rhs: &Scalar, _ctx: &mut EvalContext) -> Column
where
    L: Number + AsPrimitive<O>,
    O: Number + Sub<Output = O>,
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let b: O = scalar_as(rhs);
    let out: Buffer<O> = l.iter().map(|&a| a.as_() - b).collect();
    NumberType::<O>::upcast_column(out)
}

fn scalar_col_sub<R, O>(lhs: &Scalar, rhs: &Column, _ctx: &mut EvalContext) -> Column
where
    R: Number + AsPrimitive<O>,
    O: Number + Sub<Output = O>,
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
{
    let a: O = scalar_as(lhs);
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let out: Buffer<O> = r.iter().map(|&b| a - b.as_()).collect();
    NumberType::<O>::upcast_column(out)
}

fn scalar_scalar_sub<O>(lhs: &Scalar, rhs: &Scalar, _ctx: &mut EvalContext) -> Scalar
where
    O: Number + Sub<Output = O>,
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
{
    Scalar::Number(O::upcast_scalar(scalar_as::<O>(lhs) - scalar_as::<O>(rhs)))
}

fn col_col_mul<L, R, O>(lhs: &Column, rhs: &Column, _ctx: &mut EvalContext) -> Column
where
    L: Number + AsPrimitive<O>,
    R: Number + AsPrimitive<O>,
    O: Number + Mul<Output = O>,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let out: Buffer<O> = l
        .iter()
        .zip(r.iter())
        .map(|(&a, &b)| a.as_() * b.as_())
        .collect();
    NumberType::<O>::upcast_column(out)
}

fn col_scalar_mul<L, O>(lhs: &Column, rhs: &Scalar, _ctx: &mut EvalContext) -> Column
where
    L: Number + AsPrimitive<O>,
    O: Number + Mul<Output = O>,
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let b: O = scalar_as(rhs);
    let out: Buffer<O> = l.iter().map(|&a| a.as_() * b).collect();
    NumberType::<O>::upcast_column(out)
}

fn scalar_col_mul<R, O>(lhs: &Scalar, rhs: &Column, ctx: &mut EvalContext) -> Column
where
    R: Number + AsPrimitive<O>,
    O: Number + Mul<Output = O>,
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
{
    col_scalar_mul::<R, O>(rhs, lhs, ctx)
}

fn scalar_scalar_mul<O>(lhs: &Scalar, rhs: &Scalar, _ctx: &mut EvalContext) -> Scalar
where
    O: Number + Mul<Output = O>,
    u8: AsPrimitive<O>,
    u16: AsPrimitive<O>,
    u32: AsPrimitive<O>,
    u64: AsPrimitive<O>,
    i8: AsPrimitive<O>,
    i16: AsPrimitive<O>,
    i32: AsPrimitive<O>,
    i64: AsPrimitive<O>,
    F32: AsPrimitive<O>,
    F64: AsPrimitive<O>,
{
    Scalar::Number(O::upcast_scalar(scalar_as::<O>(lhs) * scalar_as::<O>(rhs)))
}

#[cold]
#[inline(never)]
fn set_div_zero(ctx: &mut EvalContext, row: usize) {
    ctx.set_error(row, "divided by zero");
}

#[cold]
#[inline(never)]
fn set_div_zero_all(ctx: &mut EvalContext) {
    ctx.set_all_error("divided by zero");
}

#[cold]
#[inline(never)]
fn set_div_zero_rows(ctx: &mut EvalContext, len: usize) {
    for row in 0..len {
        ctx.set_error(row, "divided by zero");
    }
}

const DIV_CHUNK_LEN: usize = 1024;

#[inline]
fn fill_f64_div_chunk<'a>(
    col: &'a Column,
    start: usize,
    len: usize,
    buf: &'a mut [f64; DIV_CHUNK_LEN],
) -> &'a [f64] {
    let end = start + len;
    let Column::Number(num) = col else {
        unreachable!("expected number column, got {}", col.data_type())
    };
    match num {
        NumberColumn::Float64(b) => {
            let slice = &b.as_slice()[start..end];
            // SAFETY: `F64` (`OrderedFloat<f64>`) is `#[repr(transparent)]` over `f64`.
            unsafe { std::slice::from_raw_parts(slice.as_ptr().cast::<f64>(), slice.len()) }
        }
        NumberColumn::Float32(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s.0 as f64;
            }
            &buf[..len]
        }
        NumberColumn::UInt8(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        NumberColumn::UInt16(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        NumberColumn::UInt32(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        NumberColumn::UInt64(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        NumberColumn::Int8(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        NumberColumn::Int16(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        NumberColumn::Int32(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
        NumberColumn::Int64(b) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s as f64;
            }
            &buf[..len]
        }
    }
}

#[inline]
fn div_slices<L, R>(l: &[L], r: &[R], ctx: &mut EvalContext) -> Column
where
    L: Number + AsPrimitive<F64>,
    R: Number + AsPrimitive<F64>,
{
    let mut out = Vec::with_capacity(l.len());
    for (row, (&a, &b)) in l.iter().zip(r.iter()).enumerate() {
        let bv: F64 = b.as_();
        if std::intrinsics::unlikely(bv == 0.0) {
            out.push(F64::default());
            set_div_zero(ctx, row);
        } else {
            out.push(a.as_() / bv);
        }
    }
    NumberType::<F64>::upcast_column(out.into())
}

fn col_col_div_erased(lhs: &Column, rhs: &Column, ctx: &mut EvalContext) -> Column {
    // Hot direct fused paths (0 temp buffer, single pass):
    match (lhs, rhs) {
        (Column::Number(NumberColumn::Float64(l)), Column::Number(NumberColumn::Float64(r))) => {
            return div_slices(l.as_slice(), r.as_slice(), ctx);
        }
        (Column::Number(NumberColumn::Int64(l)), Column::Number(NumberColumn::Int64(r))) => {
            return div_slices(l.as_slice(), r.as_slice(), ctx);
        }
        (Column::Number(NumberColumn::UInt64(l)), Column::Number(NumberColumn::UInt64(r))) => {
            return div_slices(l.as_slice(), r.as_slice(), ctx);
        }
        (Column::Number(NumberColumn::Int64(l)), Column::Number(NumberColumn::Float64(r))) => {
            return div_slices(l.as_slice(), r.as_slice(), ctx);
        }
        (Column::Number(NumberColumn::Float64(l)), Column::Number(NumberColumn::Int64(r))) => {
            return div_slices(l.as_slice(), r.as_slice(), ctx);
        }
        _ => {}
    }

    let num_rows = lhs.len();
    let mut out = Vec::with_capacity(num_rows);
    let mut buf_l = [0.0f64; DIV_CHUNK_LEN];
    let mut buf_r = [0.0f64; DIV_CHUNK_LEN];
    let mut start = 0;
    while start < num_rows {
        let len = (num_rows - start).min(DIV_CHUNK_LEN);
        let sl = fill_f64_div_chunk(lhs, start, len, &mut buf_l);
        let sr = fill_f64_div_chunk(rhs, start, len, &mut buf_r);
        for (offset, (&av, &bv)) in sl.iter().zip(sr.iter()).enumerate() {
            if std::intrinsics::unlikely(bv == 0.0) {
                out.push(F64::default());
                set_div_zero(ctx, start + offset);
            } else {
                out.push(F64::from(av / bv));
            }
        }
        start += len;
    }
    NumberType::<F64>::upcast_column(out.into())
}

fn col_scalar_div<L>(lhs: &Column, rhs: &Scalar, ctx: &mut EvalContext) -> Column
where L: Number + AsPrimitive<F64> {
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let bv: F64 = scalar_as::<F64>(rhs);
    if std::intrinsics::unlikely(bv == 0.0) {
        set_div_zero_rows(ctx, l.len());
        return NumberType::<F64>::upcast_column(vec![F64::default(); l.len()].into());
    }
    let out: Buffer<F64> = l.iter().map(|&a| a.as_() / bv).collect();
    NumberType::<F64>::upcast_column(out)
}

fn scalar_col_div<R>(lhs: &Scalar, rhs: &Column, ctx: &mut EvalContext) -> Column
where R: Number + AsPrimitive<F64> {
    let av: F64 = scalar_as::<F64>(lhs);
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let mut out = Vec::with_capacity(r.len());
    for (row, &b) in r.iter().enumerate() {
        let bv: F64 = b.as_();
        if std::intrinsics::unlikely(bv == 0.0) {
            out.push(F64::default());
            set_div_zero(ctx, row);
        } else {
            out.push(av / bv);
        }
    }
    NumberType::<F64>::upcast_column(out.into())
}

fn scalar_scalar_div(lhs: &Scalar, rhs: &Scalar, ctx: &mut EvalContext) -> Scalar {
    let bv: F64 = scalar_as::<F64>(rhs);
    if std::intrinsics::unlikely(bv == 0.0) {
        set_div_zero_all(ctx);
        return Scalar::Number(NumberScalar::Float64(F64::default()));
    }
    let av: F64 = scalar_as::<F64>(lhs);
    Scalar::Number(NumberScalar::Float64(av / bv))
}

#[inline]
fn intdiv_slices<L, R, O>(l: &[L], r: &[R], ctx: &mut EvalContext) -> Column
where
    L: Number + AsPrimitive<f64>,
    R: Number + AsPrimitive<f64>,
    F64: AsPrimitive<O>,
    O: Number,
{
    let mut out = Vec::with_capacity(l.len());
    for (row, (&a, &b)) in l.iter().zip(r.iter()).enumerate() {
        let bv = AsPrimitive::<f64>::as_(b);
        if std::intrinsics::unlikely(bv == 0.0) {
            out.push(O::default());
            set_div_zero(ctx, row);
        } else {
            out.push(F64::from(AsPrimitive::<f64>::as_(a) / bv).as_());
        }
    }
    NumberType::<O>::upcast_column(out.into())
}

fn col_col_intdiv_erased<O>(lhs: &Column, rhs: &Column, ctx: &mut EvalContext) -> Column
where
    F64: AsPrimitive<O>,
    O: Number,
{
    // Hot direct fused paths (0 temp buffer, single pass):
    match (lhs, rhs) {
        (Column::Number(NumberColumn::Int64(l)), Column::Number(NumberColumn::Int64(r))) => {
            return intdiv_slices::<i64, i64, O>(l.as_slice(), r.as_slice(), ctx);
        }
        (Column::Number(NumberColumn::Int64(l)), Column::Number(NumberColumn::Int32(r))) => {
            return intdiv_slices::<i64, i32, O>(l.as_slice(), r.as_slice(), ctx);
        }
        (Column::Number(NumberColumn::UInt64(l)), Column::Number(NumberColumn::UInt64(r))) => {
            return intdiv_slices::<u64, u64, O>(l.as_slice(), r.as_slice(), ctx);
        }
        (Column::Number(NumberColumn::Int32(l)), Column::Number(NumberColumn::Int32(r))) => {
            return intdiv_slices::<i32, i32, O>(l.as_slice(), r.as_slice(), ctx);
        }
        (Column::Number(NumberColumn::Float64(l)), Column::Number(NumberColumn::Float64(r))) => {
            return intdiv_slices::<F64, F64, O>(l.as_slice(), r.as_slice(), ctx);
        }
        _ => {}
    }

    let num_rows = lhs.len();
    let mut out = Vec::with_capacity(num_rows);
    let mut buf_l = [0.0f64; DIV_CHUNK_LEN];
    let mut buf_r = [0.0f64; DIV_CHUNK_LEN];
    let mut start = 0;
    while start < num_rows {
        let len = (num_rows - start).min(DIV_CHUNK_LEN);
        let sl = fill_f64_div_chunk(lhs, start, len, &mut buf_l);
        let sr = fill_f64_div_chunk(rhs, start, len, &mut buf_r);
        for (offset, (&av, &bv)) in sl.iter().zip(sr.iter()).enumerate() {
            if std::intrinsics::unlikely(bv == 0.0) {
                out.push(O::default());
                set_div_zero(ctx, start + offset);
            } else {
                out.push(F64::from(av / bv).as_());
            }
        }
        start += len;
    }
    NumberType::<O>::upcast_column(out.into())
}

fn col_scalar_intdiv<L, O>(lhs: &Column, rhs: &Scalar, ctx: &mut EvalContext) -> Column
where
    L: Number + AsPrimitive<f64>,
    F64: AsPrimitive<O>,
    O: Number,
{
    let l = NumberType::<L>::try_downcast_column(lhs).unwrap();
    let bv: F64 = scalar_as::<F64>(rhs);
    if std::intrinsics::unlikely(bv == 0.0) {
        set_div_zero_rows(ctx, l.len());
        return NumberType::<O>::upcast_column(vec![O::default(); l.len()].into());
    }
    let out: Buffer<O> = l
        .iter()
        .map(|&a| (F64::from(AsPrimitive::<f64>::as_(a)) / bv).as_())
        .collect();
    NumberType::<O>::upcast_column(out)
}

fn scalar_col_intdiv<R, O>(lhs: &Scalar, rhs: &Column, ctx: &mut EvalContext) -> Column
where
    R: Number + AsPrimitive<F64>,
    F64: AsPrimitive<O>,
    O: Number,
{
    let av: F64 = scalar_as::<F64>(lhs);
    let r = NumberType::<R>::try_downcast_column(rhs).unwrap();
    let mut out = Vec::with_capacity(r.len());
    for (row, &b) in r.iter().enumerate() {
        let bv: F64 = b.as_();
        if std::intrinsics::unlikely(bv == 0.0) {
            out.push(O::default());
            set_div_zero(ctx, row);
        } else {
            out.push((av / bv).as_());
        }
    }
    NumberType::<O>::upcast_column(out.into())
}

fn scalar_scalar_intdiv<O>(lhs: &Scalar, rhs: &Scalar, ctx: &mut EvalContext) -> Scalar
where
    F64: AsPrimitive<O>,
    O: Number,
{
    let bv: F64 = scalar_as::<F64>(rhs);
    if std::intrinsics::unlikely(bv == 0.0) {
        set_div_zero_all(ctx);
        return Scalar::Number(O::upcast_scalar(O::default()));
    }
    let av: F64 = scalar_as::<F64>(lhs);
    Scalar::Number(O::upcast_scalar((av / bv).as_()))
}

// --- Registration entrypoints ---

fn register_fused(
    registry: &mut FunctionRegistry,
    name: &str,
    lhs: NumberDataType,
    rhs: NumberDataType,
    out: NumberDataType,
    domain: Arc<dyn ScalarFunctionDomain>,
    stat: Option<Arc<dyn ScalarFunctionStat>>,
    eval: FusedNumericBinaryEval,
) {
    registry
        .scalar_builder(name)
        .erased_passthrough_nullable_with_stat(
            vec![DataType::Number(lhs), DataType::Number(rhs)],
            DataType::Number(out),
            domain,
            stat,
            Box::new(eval),
            Box::new(eval),
        )
        .register();
}

pub fn register_plus_ordered<L, R>(registry: &mut FunctionRegistry, swapped: bool)
where
    L: Number + AsPrimitive<AddMulResult<L, R>>,
    R: Number + AsPrimitive<AddMulResult<L, R>>,
    (L, R): ResultTypeOfBinary,
    AddMulResult<L, R>: ResultTypeOfUnary + Add<Output = AddMulResult<L, R>>,
    u8: AsPrimitive<AddMulResult<L, R>>,
    u16: AsPrimitive<AddMulResult<L, R>>,
    u32: AsPrimitive<AddMulResult<L, R>>,
    u64: AsPrimitive<AddMulResult<L, R>>,
    i8: AsPrimitive<AddMulResult<L, R>>,
    i16: AsPrimitive<AddMulResult<L, R>>,
    i32: AsPrimitive<AddMulResult<L, R>>,
    i64: AsPrimitive<AddMulResult<L, R>>,
    F32: AsPrimitive<AddMulResult<L, R>>,
    F64: AsPrimitive<AddMulResult<L, R>>,
{
    type O<L, R> = AddMulResult<L, R>;
    let out = O::<L, R>::data_type();
    let (lhs_ty, rhs_ty, col_scalar, scalar_col) = if swapped {
        (
            R::data_type(),
            L::data_type(),
            col_scalar_add::<R, O<L, R>> as fn(&Column, &Scalar, &mut EvalContext) -> Column,
            scalar_col_add::<L, O<L, R>> as fn(&Scalar, &Column, &mut EvalContext) -> Column,
        )
    } else {
        (
            L::data_type(),
            R::data_type(),
            col_scalar_add::<L, O<L, R>> as fn(&Column, &Scalar, &mut EvalContext) -> Column,
            scalar_col_add::<R, O<L, R>> as fn(&Scalar, &Column, &mut EvalContext) -> Column,
        )
    };
    let eval = FusedNumericBinaryEval {
        col_col: col_col_add::<L, R, O<L, R>>,
        col_scalar,
        scalar_col,
        scalar_scalar: scalar_scalar_add::<O<L, R>>,
        swapped_col_col: swapped,
    };
    register_fused(
        registry,
        "plus",
        lhs_ty,
        rhs_ty,
        out,
        Arc::new(NumericArithDomain {
            op: ArithDomainOp::Plus,
            out,
        }),
        Some(Arc::new(PlusStat { out })),
        eval,
    );
}

pub fn register_plus<L, R>(registry: &mut FunctionRegistry)
where
    L: Number + AsPrimitive<AddMulResult<L, R>>,
    R: Number + AsPrimitive<AddMulResult<L, R>>,
    (L, R): ResultTypeOfBinary,
    AddMulResult<L, R>: ResultTypeOfUnary + Add<Output = AddMulResult<L, R>>,
    u8: AsPrimitive<AddMulResult<L, R>>,
    u16: AsPrimitive<AddMulResult<L, R>>,
    u32: AsPrimitive<AddMulResult<L, R>>,
    u64: AsPrimitive<AddMulResult<L, R>>,
    i8: AsPrimitive<AddMulResult<L, R>>,
    i16: AsPrimitive<AddMulResult<L, R>>,
    i32: AsPrimitive<AddMulResult<L, R>>,
    i64: AsPrimitive<AddMulResult<L, R>>,
    F32: AsPrimitive<AddMulResult<L, R>>,
    F64: AsPrimitive<AddMulResult<L, R>>,
{
    register_plus_ordered::<L, R>(registry, false);
}

pub fn register_minus<L, R>(registry: &mut FunctionRegistry)
where
    L: Number + AsPrimitive<MinusResult<L, R>>,
    R: Number + AsPrimitive<MinusResult<L, R>>,
    (L, R): ResultTypeOfBinary,
    MinusResult<L, R>: ResultTypeOfUnary + Sub<Output = MinusResult<L, R>>,
    u8: AsPrimitive<MinusResult<L, R>>,
    u16: AsPrimitive<MinusResult<L, R>>,
    u32: AsPrimitive<MinusResult<L, R>>,
    u64: AsPrimitive<MinusResult<L, R>>,
    i8: AsPrimitive<MinusResult<L, R>>,
    i16: AsPrimitive<MinusResult<L, R>>,
    i32: AsPrimitive<MinusResult<L, R>>,
    i64: AsPrimitive<MinusResult<L, R>>,
    F32: AsPrimitive<MinusResult<L, R>>,
    F64: AsPrimitive<MinusResult<L, R>>,
{
    type O<L, R> = MinusResult<L, R>;
    let out = O::<L, R>::data_type();
    let eval = FusedNumericBinaryEval {
        col_col: col_col_sub::<L, R, O<L, R>>,
        col_scalar: col_scalar_sub::<L, O<L, R>>,
        scalar_col: scalar_col_sub::<R, O<L, R>>,
        scalar_scalar: scalar_scalar_sub::<O<L, R>>,
        swapped_col_col: false,
    };
    register_fused(
        registry,
        "minus",
        L::data_type(),
        R::data_type(),
        out,
        Arc::new(NumericArithDomain {
            op: ArithDomainOp::Minus,
            out,
        }),
        None,
        eval,
    );
}

pub fn register_multiply_ordered<L, R>(registry: &mut FunctionRegistry, swapped: bool)
where
    L: Number + AsPrimitive<AddMulResult<L, R>>,
    R: Number + AsPrimitive<AddMulResult<L, R>>,
    (L, R): ResultTypeOfBinary,
    AddMulResult<L, R>: ResultTypeOfUnary + Mul<Output = AddMulResult<L, R>>,
    u8: AsPrimitive<AddMulResult<L, R>>,
    u16: AsPrimitive<AddMulResult<L, R>>,
    u32: AsPrimitive<AddMulResult<L, R>>,
    u64: AsPrimitive<AddMulResult<L, R>>,
    i8: AsPrimitive<AddMulResult<L, R>>,
    i16: AsPrimitive<AddMulResult<L, R>>,
    i32: AsPrimitive<AddMulResult<L, R>>,
    i64: AsPrimitive<AddMulResult<L, R>>,
    F32: AsPrimitive<AddMulResult<L, R>>,
    F64: AsPrimitive<AddMulResult<L, R>>,
{
    type O<L, R> = AddMulResult<L, R>;
    let out = O::<L, R>::data_type();
    let (lhs_ty, rhs_ty, col_scalar, scalar_col) = if swapped {
        (
            R::data_type(),
            L::data_type(),
            col_scalar_mul::<R, O<L, R>> as fn(&Column, &Scalar, &mut EvalContext) -> Column,
            scalar_col_mul::<L, O<L, R>> as fn(&Scalar, &Column, &mut EvalContext) -> Column,
        )
    } else {
        (
            L::data_type(),
            R::data_type(),
            col_scalar_mul::<L, O<L, R>> as fn(&Column, &Scalar, &mut EvalContext) -> Column,
            scalar_col_mul::<R, O<L, R>> as fn(&Scalar, &Column, &mut EvalContext) -> Column,
        )
    };
    let eval = FusedNumericBinaryEval {
        col_col: col_col_mul::<L, R, O<L, R>>,
        col_scalar,
        scalar_col,
        scalar_scalar: scalar_scalar_mul::<O<L, R>>,
        swapped_col_col: swapped,
    };
    register_fused(
        registry,
        "multiply",
        lhs_ty,
        rhs_ty,
        out,
        Arc::new(NumericArithDomain {
            op: ArithDomainOp::Multiply,
            out,
        }),
        None,
        eval,
    );
}

pub fn register_multiply<L, R>(registry: &mut FunctionRegistry)
where
    L: Number + AsPrimitive<AddMulResult<L, R>>,
    R: Number + AsPrimitive<AddMulResult<L, R>>,
    (L, R): ResultTypeOfBinary,
    AddMulResult<L, R>: ResultTypeOfUnary + Mul<Output = AddMulResult<L, R>>,
    u8: AsPrimitive<AddMulResult<L, R>>,
    u16: AsPrimitive<AddMulResult<L, R>>,
    u32: AsPrimitive<AddMulResult<L, R>>,
    u64: AsPrimitive<AddMulResult<L, R>>,
    i8: AsPrimitive<AddMulResult<L, R>>,
    i16: AsPrimitive<AddMulResult<L, R>>,
    i32: AsPrimitive<AddMulResult<L, R>>,
    i64: AsPrimitive<AddMulResult<L, R>>,
    F32: AsPrimitive<AddMulResult<L, R>>,
    F64: AsPrimitive<AddMulResult<L, R>>,
{
    register_multiply_ordered::<L, R>(registry, false);
}

pub fn divide_function<L: AsPrimitive<F64>, R: AsPrimitive<F64>>(
    a: L,
    b: R,
    output: &mut Vec<F64>,
) -> Result<(), &'static str> {
    let b: F64 = b.as_();
    if std::intrinsics::unlikely(b == 0.0) {
        output.push(F64::default());
        return Err("divided by zero");
    }
    output.push((AsPrimitive::<F64>::as_(a)) / b);
    Ok(())
}

pub fn register_divide<L, R>(registry: &mut FunctionRegistry)
where
    L: Number + AsPrimitive<F64>,
    R: Number + AsPrimitive<F64>,
{
    let eval = FusedNumericBinaryEval {
        col_col: col_col_div_erased,
        col_scalar: col_scalar_div::<L>,
        scalar_col: scalar_col_div::<R>,
        scalar_scalar: scalar_scalar_div,
        swapped_col_col: false,
    };
    register_fused(
        registry,
        "divide",
        L::data_type(),
        R::data_type(),
        NumberDataType::Float64,
        Arc::new(FunctionDomain::<AnyType>::MayThrow),
        None,
        eval,
    );
}

pub fn div0_function<L: AsPrimitive<F64>, R: AsPrimitive<F64>>(a: L, b: R, output: &mut Vec<F64>) {
    let b: F64 = b.as_();
    if std::intrinsics::unlikely(b == 0.0) {
        output.push(F64::default());
    } else {
        output.push(AsPrimitive::<F64>::as_(a) / b);
    }
}

pub fn divnull_function<L: AsPrimitive<F64>, R: AsPrimitive<F64>>(a: L, b: R) -> Option<F64> {
    let b: F64 = b.as_();
    if std::intrinsics::unlikely(b == 0.0) {
        None
    } else {
        Some(AsPrimitive::<F64>::as_(a) / b)
    }
}

pub fn register_intdiv<L, R>(registry: &mut FunctionRegistry)
where
    L: Number + AsPrimitive<f64>,
    R: Number + AsPrimitive<F64>,
    (L, R): ResultTypeOfBinary,
    F64: AsPrimitive<IntDivResult<L, R>>,
{
    type O<L, R> = IntDivResult<L, R>;
    let eval = FusedNumericBinaryEval {
        col_col: col_col_intdiv_erased::<O<L, R>>,
        col_scalar: col_scalar_intdiv::<L, O<L, R>>,
        scalar_col: scalar_col_intdiv::<R, O<L, R>>,
        scalar_scalar: scalar_scalar_intdiv::<O<L, R>>,
        swapped_col_col: false,
    };
    register_fused(
        registry,
        "div",
        L::data_type(),
        R::data_type(),
        O::<L, R>::data_type(),
        Arc::new(FunctionDomain::<AnyType>::MayThrow),
        None,
        eval,
    );
}

pub fn register_modulo<L, R>(registry: &mut FunctionRegistry)
where
    L: Number + AsPrimitive<LeastSuperResult<L, R>>,
    R: Number + AsPrimitive<LeastSuperResult<L, R>> + AsPrimitive<F64> + AsPrimitive<f64>,
    (L, R): ResultTypeOfBinary,
    LeastSuperResult<L, R>: Number
        + AsPrimitive<ModuloResult<L, R>>
        + Rem<Output = LeastSuperResult<L, R>>
        + ModuloScalarKernel<L, ModuloResult<L, R>>
        + ModuloValue,
    ModuloResult<L, R>: Number,
    u8: AsPrimitive<LeastSuperResult<L, R>>,
    u16: AsPrimitive<LeastSuperResult<L, R>>,
    u32: AsPrimitive<LeastSuperResult<L, R>>,
    u64: AsPrimitive<LeastSuperResult<L, R>>,
    i8: AsPrimitive<LeastSuperResult<L, R>>,
    i16: AsPrimitive<LeastSuperResult<L, R>>,
    i32: AsPrimitive<LeastSuperResult<L, R>>,
    i64: AsPrimitive<LeastSuperResult<L, R>>,
    F32: AsPrimitive<LeastSuperResult<L, R>>,
    F64: AsPrimitive<LeastSuperResult<L, R>>,
{
    type M<L, R> = LeastSuperResult<L, R>;
    type O<L, R> = ModuloResult<L, R>;
    let calc = M::<L, R>::data_type();
    let out = O::<L, R>::data_type();
    let eval = FusedNumericBinaryEval {
        col_col: modulo_col_col::<L, R, M<L, R>, O<L, R>>,
        col_scalar: modulo_col_scalar::<L, M<L, R>, O<L, R>>,
        scalar_col: modulo_scalar_col::<R, M<L, R>, O<L, R>>,
        scalar_scalar: modulo_scalar_scalar::<M<L, R>, O<L, R>>,
        swapped_col_col: false,
    };
    register_fused(
        registry,
        "modulo",
        L::data_type(),
        R::data_type(),
        out,
        Arc::new(ModuloDomain { calc, out }),
        Some(Arc::new(ModuloStat { calc, out })),
        eval,
    );
}

pub fn register_div_arithmetic(registry: &mut FunctionRegistry) {
    registry
        .register_passthrough_nullable_2_arg::<NumberType<F64>, NumberType<F64>, NumberType<F64>, _, _>(
            "div0",
            |_, _, _| FunctionDomain::Full,
            vectorize_with_builder_2_arg::<NumberType<F64>, NumberType<F64>, NumberType<F64>>(
                |a, b, output, _ctx| div0_function(a, b, output),
            ),
        );

    registry.register_2_arg_core::<
        NullableType<NumberType<F64>>,
        NullableType<NumberType<F64>>,
        NullableType<NumberType<F64>>,
        _,
        _,
    >(
        "divnull",
        |_, _, _| FunctionDomain::Full,
        vectorize_2_arg::<
            NullableType<NumberType<F64>>,
            NullableType<NumberType<F64>>,
            NullableType<NumberType<F64>>,
        >(|a, b, _| match (a, b) {
            (Some(a), Some(b)) => divnull_function(a, b),
            _ => None,
        }),
    );
}

pub fn register_numeric_basic_arithmetic(registry: &mut FunctionRegistry) {
    for name in ["plus", "minus", "multiply", "divide", "div", "modulo"] {
        registry
            .properties
            .entry(name.to_string())
            .or_default()
            .dictionary_eval = true;
    }
    register_div_arithmetic(registry);

    for left in ALL_INTEGER_TYPES {
        for right in ALL_FLOAT_TYPES {
            with_integer_mapped_type!(|L| match left {
                NumberDataType::L => with_float_mapped_type!(|R| match right {
                    NumberDataType::R => {
                        register_plus_ordered::<L, R>(registry, false);
                        register_minus::<L, R>(registry);
                        register_multiply_ordered::<L, R>(registry, false);
                        register_divide::<L, R>(registry);
                        register_intdiv::<L, R>(registry);
                        register_modulo::<L, R>(registry);
                    }
                    _ => unreachable!(),
                }),
                _ => unreachable!(),
            });
        }
    }

    for left in ALL_FLOAT_TYPES {
        for right in ALL_INTEGER_TYPES {
            with_float_mapped_type!(|L| match left {
                NumberDataType::L => with_integer_mapped_type!(|R| match right {
                    NumberDataType::R => {
                        // Reuse the canonical `(int, float)` kernels for commutative ops.
                        register_plus_ordered::<R, L>(registry, true);
                        register_minus::<L, R>(registry);
                        register_multiply_ordered::<R, L>(registry, true);
                        register_divide::<L, R>(registry);
                        register_intdiv::<L, R>(registry);
                        register_modulo::<L, R>(registry);
                    }
                    _ => unreachable!(),
                }),
                _ => unreachable!(),
            });
        }
    }

    for left in ALL_FLOAT_TYPES {
        for right in ALL_FLOAT_TYPES {
            let swapped = number_type_rank(*left) > number_type_rank(*right);
            with_float_mapped_type!(|L| match left {
                NumberDataType::L => with_float_mapped_type!(|R| match right {
                    NumberDataType::R => {
                        if swapped {
                            register_plus_ordered::<R, L>(registry, true);
                            register_minus::<L, R>(registry);
                            register_multiply_ordered::<R, L>(registry, true);
                        } else {
                            register_plus_ordered::<L, R>(registry, false);
                            register_minus::<L, R>(registry);
                            register_multiply_ordered::<L, R>(registry, false);
                        }
                        register_divide::<L, R>(registry);
                        register_intdiv::<L, R>(registry);
                        register_modulo::<L, R>(registry);
                    }
                    _ => unreachable!(),
                }),
                _ => unreachable!(),
            });
        }
    }
}
