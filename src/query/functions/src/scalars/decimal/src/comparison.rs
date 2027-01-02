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
use std::hint::unlikely;
use std::marker::PhantomData;
use std::sync::Arc;

use databend_common_expression::Column;
use databend_common_expression::Domain;
use databend_common_expression::EvalContext;
use databend_common_expression::Function;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionFactory;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::FunctionSignature;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarFunction;
use databend_common_expression::ScalarFunctionDomain;
use databend_common_expression::SimpleDomainCmp;
use databend_common_expression::Value;
use databend_common_expression::comparison::ConstantComparison;
use databend_common_expression::comparison::ConstantComparisonAdapter;
use databend_common_expression::comparison::GtOp;
use databend_common_expression::comparison::GteOp;
use databend_common_expression::comparison::LtOp;
use databend_common_expression::comparison::LteOp;
use databend_common_expression::comparison::StatComparisonOp;
use databend_common_expression::comparison::null_comparison_stat;
use databend_common_expression::function_stat::ReturnStat;
use databend_common_expression::function_stat::ScalarFunctionStat;
use databend_common_expression::function_stat::StatArgs;
use databend_common_expression::stat_distribution::StatBinaryArg;
use databend_common_expression::types::decimal::*;
use databend_common_expression::types::i256;
use databend_common_expression::types::*;

use crate::decimal::DecimalExt;

#[inline]
fn compare_multiplier(scale_a: u8, scale_b: u8) -> (u8, u8) {
    (
        (scale_b - std::cmp::min(scale_a, scale_b)),
        (scale_a - std::cmp::min(scale_a, scale_b)),
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DecimalCmpOp {
    Eq,
    NotEq,
    Lt,
    Lte,
    Gt,
    Gte,
}

impl DecimalCmpOp {
    const fn name(self) -> &'static str {
        match self {
            DecimalCmpOp::Eq => "eq",
            DecimalCmpOp::NotEq => "noteq",
            DecimalCmpOp::Lt => "lt",
            DecimalCmpOp::Lte => "lte",
            DecimalCmpOp::Gt => "gt",
            DecimalCmpOp::Gte => "gte",
        }
    }

    #[inline(always)]
    fn is(self, o: Ordering) -> bool {
        match self {
            DecimalCmpOp::Eq => o.is_eq(),
            DecimalCmpOp::NotEq => o.is_ne(),
            DecimalCmpOp::Lt => o.is_lt(),
            DecimalCmpOp::Lte => o.is_le(),
            DecimalCmpOp::Gt => o.is_gt(),
            DecimalCmpOp::Gte => o.is_ge(),
        }
    }

    fn domain_op<T: SimpleDomainCmp>(self, a: &T, b: &T) -> FunctionDomain<BooleanType> {
        match self {
            DecimalCmpOp::Eq => a.domain_eq(b),
            DecimalCmpOp::NotEq => a.domain_noteq(b),
            DecimalCmpOp::Lt => a.domain_lt(b),
            DecimalCmpOp::Lte => a.domain_lte(b),
            DecimalCmpOp::Gt => a.domain_gt(b),
            DecimalCmpOp::Gte => a.domain_gte(b),
        }
    }
}

fn register_decimal_compare_op(
    registry: &mut FunctionRegistry,
    op: DecimalCmpOp,
    derive_stat: Arc<dyn ScalarFunctionStat>,
) {
    let factory = FunctionFactory::Closure(Box::new(move |_, args_type: &[DataType]| {
        if args_type.len() != 2 {
            return None;
        }

        let has_nullable = args_type.iter().any(|x| x.is_nullable_or_null());
        let args_type: Vec<DataType> = args_type.iter().map(|x| x.remove_nullable()).collect();

        // Only works for one of is decimal types
        if !args_type[0].is_decimal() && !args_type[1].is_decimal() {
            return None;
        }

        let sig_types = vec![
            DataType::Decimal(args_type[0].get_decimal_properties()?),
            DataType::Decimal(args_type[1].get_decimal_properties()?),
        ];

        // Comparison between different decimal types must be same signature types
        let signature = FunctionSignature {
            name: op.name().to_string(),
            args_type: sig_types,
            return_type: DataType::Boolean,
        };

        Some(Arc::new(Function::with_passthrough_nullable_boxed(
            signature,
            Box::new(DecimalComparisonDomain { op }),
            Box::new(DecimalCmp { op }),
            Some(Box::new(Arc::clone(&derive_stat))),
            has_nullable,
        )))
    }));
    registry.register_function_factory(op.name(), factory);
}

#[derive(Default, Clone, Copy)]
struct DecimalEqualityStat {
    not_eq: bool,
}

impl ScalarFunctionStat for DecimalEqualityStat {
    fn stat_eval(
        &self,
        _: &FunctionContext,
        args: StatArgs<'_>,
    ) -> Result<Option<ReturnStat>, String> {
        let stat = StatBinaryArg {
            cardinality: args.cardinality,
            args: args.args.as_array().unwrap(),
        };
        derive_decimal_equality_stat(stat, self.not_eq)
    }
}

#[derive(Default, Clone)]
struct DecimalRangeStat<Op> {
    _op: PhantomData<Op>,
}

impl<Op: StatComparisonOp + Send + Sync + 'static> ScalarFunctionStat for DecimalRangeStat<Op> {
    fn stat_eval(
        &self,
        _: &FunctionContext,
        args: StatArgs<'_>,
    ) -> Result<Option<ReturnStat>, String> {
        let stat = StatBinaryArg {
            cardinality: args.cardinality,
            args: args.args.as_array().unwrap(),
        };
        derive_decimal_range_stat::<Op>(stat)
    }
}

fn derive_decimal_equality_stat(
    stat: StatBinaryArg,
    not_eq: bool,
) -> Result<Option<ReturnStat>, String> {
    if let Some(stat) = null_comparison_stat(&stat) {
        return Ok(Some(stat));
    }

    let Some((input, _)) = ConstantComparison::<DecimalComparisonStat>::from_args(&stat)? else {
        return Ok(None);
    };

    let minmax_cmp = input
        .domain
        .as_ref()
        .map(decimal_minmax)
        .and_then(|(min, max)| {
            Some((
                input.constant.cmp_exact(&min)?,
                input.constant.cmp_exact(&max)?,
            ))
        });
    let true_count = input.equality_true_count(minmax_cmp, not_eq);
    Ok(true_count.map(|true_count| input.boolean_stat(true_count)))
}

fn derive_decimal_range_stat<Op: StatComparisonOp>(
    stat: StatBinaryArg,
) -> Result<Option<ReturnStat>, String> {
    if let Some(stat) = null_comparison_stat(&stat) {
        return Ok(Some(stat));
    }

    let Some((input, reverse)) = ConstantComparison::<DecimalComparisonStat>::from_args(&stat)?
    else {
        return Ok(None);
    };

    let Some((min, max)) = input.domain.as_ref().map(decimal_minmax) else {
        return Ok(None);
    };
    let (Some(cmp_min), Some(cmp_max)) = (
        input.constant.cmp_exact(&min),
        input.constant.cmp_exact(&max),
    ) else {
        return Ok(None);
    };
    Ok(if reverse {
        Op::Reverse::range_true_count(input.stat.ndv, input.non_null_cardinality, cmp_min, cmp_max)
    } else {
        Op::range_true_count(input.stat.ndv, input.non_null_cardinality, cmp_min, cmp_max)
    }
    .map(|true_count| input.boolean_stat(true_count)))
}

#[derive(Clone, Copy)]
struct DecimalComparisonStat;

impl ConstantComparisonAdapter for DecimalComparisonStat {
    type Value = DecimalStatValue;
    type Domain = DecimalDomain;

    fn constant(scalar: Scalar) -> Result<DecimalStatValue, String> {
        let Scalar::Decimal(value) = scalar else {
            return Err("decimal comparison constant downcast failed".to_string());
        };
        Ok(DecimalStatValue::from_scalar(value))
    }

    fn domain(domain: &Domain) -> Result<DecimalDomain, String> {
        domain
            .as_decimal()
            .cloned()
            .ok_or_else(|| "decimal comparison domain downcast failed".to_string())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DecimalStatValue {
    value: i256,
    scale: u8,
}

impl DecimalStatValue {
    fn from_scalar(scalar: DecimalScalar) -> Self {
        match scalar {
            DecimalScalar::Decimal64(value, size) => Self {
                value: value.into(),
                scale: size.scale(),
            },
            DecimalScalar::Decimal128(value, size) => Self {
                value: value.into(),
                scale: size.scale(),
            },
            DecimalScalar::Decimal256(value, size) => Self {
                value,
                scale: size.scale(),
            },
        }
    }

    fn from_parts<T: Into<i256>>(value: T, size: DecimalSize) -> Self {
        Self {
            value: value.into(),
            scale: size.scale(),
        }
    }

    fn scaled_value(self, scale: u8) -> Option<i256> {
        debug_assert!(scale >= self.scale);
        self.value.checked_mul(i256::e(scale - self.scale))
    }

    fn cmp_exact(&self, other: &Self) -> Option<Ordering> {
        if self.value.signum() != other.value.signum() {
            return Some(self.value.cmp(&other.value));
        }

        let scale = self.scale.max(other.scale);
        match (self.scaled_value(scale), other.scaled_value(scale)) {
            (Some(left), Some(right)) => Some(left.cmp(&right)),
            _ => None,
        }
    }
}

fn decimal_minmax(domain: &DecimalDomain) -> (DecimalStatValue, DecimalStatValue) {
    match domain {
        DecimalDomain::Decimal64(domain, size) => (
            DecimalStatValue::from_parts(domain.min, *size),
            DecimalStatValue::from_parts(domain.max, *size),
        ),
        DecimalDomain::Decimal128(domain, size) => (
            DecimalStatValue::from_parts(domain.min, *size),
            DecimalStatValue::from_parts(domain.max, *size),
        ),
        DecimalDomain::Decimal256(domain, size) => (
            DecimalStatValue::from_parts(domain.min, *size),
            DecimalStatValue::from_parts(domain.max, *size),
        ),
    }
}

#[derive(Clone, Copy)]
struct DecimalComparisonDomain {
    op: DecimalCmpOp,
}

impl ScalarFunctionDomain for DecimalComparisonDomain {
    fn domain_eval(&self, _: &FunctionContext, domains: &[Domain]) -> FunctionDomain<AnyType> {
        let d1 = domains[0].as_decimal().unwrap();
        let d2 = domains[1].as_decimal().unwrap();

        let (s1, s2) = (d1.decimal_size().scale(), d2.decimal_size().scale());
        let (m1, m2) = compare_multiplier(s1, s2);

        let (min1, max1) = match d1 {
            DecimalDomain::Decimal64(domain, _) => (domain.min.into(), domain.max.into()),
            DecimalDomain::Decimal128(domain, _) => (domain.min.into(), domain.max.into()),
            DecimalDomain::Decimal256(domain, _) => (domain.min, domain.max),
        };

        let (min2, max2) = match d2 {
            DecimalDomain::Decimal64(domain, _) => (domain.min.into(), domain.max.into()),
            DecimalDomain::Decimal128(domain, _) => (domain.min.into(), domain.max.into()),
            DecimalDomain::Decimal256(domain, _) => (domain.min, domain.max),
        };

        let d1 = SimpleDomain {
            min: min1.checked_mul(i256::e(m1)).unwrap_or(i256::DECIMAL_MIN),
            max: max1.checked_mul(i256::e(m1)).unwrap_or(i256::DECIMAL_MAX),
        };

        let d2 = SimpleDomain {
            min: min2.checked_mul(i256::e(m2)).unwrap_or(i256::DECIMAL_MIN),
            max: max2.checked_mul(i256::e(m2)).unwrap_or(i256::DECIMAL_MAX),
        };

        self.op.domain_op(&d1, &d2).map(Domain::Boolean)
    }
}

trait DecimalSliceExt: DecimalExt {
    fn column_slice(col: &Column) -> Option<&[Self]>;
}

impl DecimalSliceExt for i64 {
    #[inline(always)]
    fn column_slice(col: &Column) -> Option<&[Self]> {
        match col {
            Column::Decimal(DecimalColumn::Decimal64(b, _)) => Some(b.as_slice()),
            _ => None,
        }
    }
}

impl DecimalSliceExt for i128 {
    #[inline(always)]
    fn column_slice(col: &Column) -> Option<&[Self]> {
        match col {
            Column::Decimal(DecimalColumn::Decimal128(b, _)) => Some(b.as_slice()),
            _ => None,
        }
    }
}

impl DecimalSliceExt for i256 {
    #[inline(always)]
    fn column_slice(col: &Column) -> Option<&[Self]> {
        match col {
            Column::Decimal(DecimalColumn::Decimal256(b, _)) => Some(b.as_slice()),
            _ => None,
        }
    }
}

#[inline(always)]
fn eval_same_scale_with<D: DecimalSliceExt, F: Fn(D, D) -> bool>(
    lhs: &Value<AnyType>,
    rhs: &Value<AnyType>,
    f: F,
) -> Value<AnyType> {
    match (lhs, rhs) {
        (Value::Scalar(a), Value::Scalar(b)) => {
            let a = DecimalType::<D>::try_downcast_scalar(&a.as_ref()).unwrap();
            let b = DecimalType::<D>::try_downcast_scalar(&b.as_ref()).unwrap();
            Value::Scalar(Scalar::Boolean(f(a, b)))
        }
        (Value::Column(a), Value::Scalar(b)) => {
            let a = D::column_slice(a).unwrap();
            let b = DecimalType::<D>::try_downcast_scalar(&b.as_ref()).unwrap();
            let out = Bitmap::collect_bool(a.len(), |i| {
                // SAFETY: `Bitmap::collect_bool` passes `i in 0..a.len()`.
                f(unsafe { *a.get_unchecked(i) }, b)
            });
            Value::Column(Column::Boolean(out))
        }
        (Value::Scalar(a), Value::Column(b)) => {
            let a = DecimalType::<D>::try_downcast_scalar(&a.as_ref()).unwrap();
            let b = D::column_slice(b).unwrap();
            let out = Bitmap::collect_bool(b.len(), |i| {
                // SAFETY: `Bitmap::collect_bool` passes `i in 0..b.len()`.
                f(a, unsafe { *b.get_unchecked(i) })
            });
            Value::Column(Column::Boolean(out))
        }
        (Value::Column(a), Value::Column(b)) => {
            let a = D::column_slice(a).unwrap();
            let b = D::column_slice(b).unwrap();
            assert_eq!(a.len(), b.len());
            let out = Bitmap::collect_bool(a.len(), |i| {
                // SAFETY: `a.len() == b.len()` and `i in 0..a.len()`.
                f(unsafe { *a.get_unchecked(i) }, unsafe {
                    *b.get_unchecked(i)
                })
            });
            Value::Column(Column::Boolean(out))
        }
    }
}

/// Fast direct-slice comparison when both operands have the same decimal width
/// and equal scales (the common hot path). Canonicalizes `Gt`/`Gte` by swapping
/// operands into `Lt`/`Lte`.
fn eval_same_scale<D: DecimalSliceExt>(
    lhs: &Value<AnyType>,
    rhs: &Value<AnyType>,
    op: DecimalCmpOp,
) -> Value<AnyType> {
    let (lhs, rhs, op) = match op {
        DecimalCmpOp::Gt => (rhs, lhs, DecimalCmpOp::Lt),
        DecimalCmpOp::Gte => (rhs, lhs, DecimalCmpOp::Lte),
        other => (lhs, rhs, other),
    };
    match op {
        DecimalCmpOp::Eq => eval_same_scale_with::<D, _>(lhs, rhs, |a, b| a == b),
        DecimalCmpOp::NotEq => eval_same_scale_with::<D, _>(lhs, rhs, |a, b| a != b),
        DecimalCmpOp::Lt => eval_same_scale_with::<D, _>(lhs, rhs, |a, b| a < b),
        DecimalCmpOp::Lte => eval_same_scale_with::<D, _>(lhs, rhs, |a, b| a <= b),
        DecimalCmpOp::Gt | DecimalCmpOp::Gte => unreachable!(),
    }
}

/// Scales `a` by `f_a` (`f_a > 1`, `f_b == 1`) and compares against `b`.
#[inline(always)]
fn cmp_scale_lhs<D: DecimalExt>(a: D, b: D, f_a: D) -> Ordering {
    if unlikely(a.signum() != b.signum()) {
        return a.cmp(&b);
    }
    match a.checked_mul(f_a) {
        Some(scaled_a) => scaled_a.cmp(&b),
        None => {
            if a.signum() > D::zero() {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
    }
}

/// Scales `b` by `f_b` (`f_b > 1`, `f_a == 1`) and compares `a` against scaled `b`.
#[inline(always)]
fn cmp_scale_rhs<D: DecimalExt>(a: D, b: D, f_b: D) -> Ordering {
    if unlikely(a.signum() != b.signum()) {
        return a.cmp(&b);
    }
    match b.checked_mul(f_b) {
        Some(scaled_b) => a.cmp(&scaled_b),
        None => {
            if b.signum() > D::zero() {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
    }
}

#[inline(always)]
fn cmp_general_ord<D: DecimalExt>(a: D, b: D, f_a: D, f_b: D) -> Ordering {
    if f_a == f_b {
        a.cmp(&b)
    } else if f_b == D::one() {
        cmp_scale_lhs(a, b, f_a)
    } else {
        cmp_scale_rhs(a, b, f_b)
    }
}

#[inline]
fn decimal_scalar_as<T: DecimalExt>(scalar: &Scalar) -> T {
    let Scalar::Decimal(dec) = scalar else {
        unreachable!("expected decimal scalar, got {scalar:?}")
    };
    match *dec {
        DecimalScalar::Decimal64(v, _) => v.as_decimal::<T>(),
        DecimalScalar::Decimal128(v, _) => v.as_decimal::<T>(),
        DecimalScalar::Decimal256(v, _) => v.as_decimal::<T>(),
    }
}

const DECIMAL_CHUNK_LEN: usize = 1024;

#[inline]
fn fill_decimal_chunk<'a, T: DecimalSliceExt>(
    col: &'a Column,
    same_slice: Option<&'a [T]>,
    start: usize,
    len: usize,
    buf: &'a mut [T; DECIMAL_CHUNK_LEN],
) -> &'a [T] {
    let end = start + len;
    if let Some(same) = same_slice {
        return &same[start..end];
    }
    let Column::Decimal(dec) = col else {
        unreachable!("expected decimal column, got {}", col.data_type())
    };
    match dec {
        DecimalColumn::Decimal64(b, _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s.as_decimal::<T>();
            }
        }
        DecimalColumn::Decimal128(b, _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s.as_decimal::<T>();
            }
        }
        DecimalColumn::Decimal256(b, _) => {
            for (d, &s) in buf[..len].iter_mut().zip(&b.as_slice()[start..end]) {
                *d = s.as_decimal::<T>();
            }
        }
    }
    &buf[..len]
}

#[inline(always)]
fn eval_general_slices<T: DecimalExt>(
    sa: &[T],
    sb: &[T],
    f_a: T,
    f_b: T,
    op: DecimalCmpOp,
) -> Bitmap {
    let len = sa.len();
    assert_eq!(len, sb.len());
    macro_rules! run_op {
        ($pred:expr) => {
            if f_a == f_b {
                Bitmap::collect_bool(len, |i| {
                    let x = unsafe { *sa.get_unchecked(i) };
                    let y = unsafe { *sb.get_unchecked(i) };
                    ($pred)(x.cmp(&y))
                })
            } else if f_b == T::one() {
                Bitmap::collect_bool(len, |i| {
                    let x = unsafe { *sa.get_unchecked(i) };
                    let y = unsafe { *sb.get_unchecked(i) };
                    ($pred)(cmp_scale_lhs(x, y, f_a))
                })
            } else {
                Bitmap::collect_bool(len, |i| {
                    let x = unsafe { *sa.get_unchecked(i) };
                    let y = unsafe { *sb.get_unchecked(i) };
                    ($pred)(cmp_scale_rhs(x, y, f_b))
                })
            }
        };
    }
    match op {
        DecimalCmpOp::Eq => run_op!(Ordering::is_eq),
        DecimalCmpOp::NotEq => run_op!(Ordering::is_ne),
        DecimalCmpOp::Lt => run_op!(Ordering::is_lt),
        DecimalCmpOp::Lte => run_op!(Ordering::is_le),
        DecimalCmpOp::Gt | DecimalCmpOp::Gte => unreachable!(),
    }
}

#[inline(always)]
fn extend_general_chunk<T: DecimalExt>(
    out: &mut MutableBitmap,
    sa: &[T],
    sb: &[T],
    f_a: T,
    f_b: T,
    op: DecimalCmpOp,
) {
    macro_rules! run_chunk {
        ($pred:expr) => {
            if f_a == f_b {
                out.extend_from_trusted_len_iter(
                    sa.iter().zip(sb.iter()).map(|(&x, &y)| ($pred)(x.cmp(&y))),
                );
            } else if f_b == T::one() {
                out.extend_from_trusted_len_iter(
                    sa.iter()
                        .zip(sb.iter())
                        .map(|(&x, &y)| ($pred)(cmp_scale_lhs(x, y, f_a))),
                );
            } else {
                out.extend_from_trusted_len_iter(
                    sa.iter()
                        .zip(sb.iter())
                        .map(|(&x, &y)| ($pred)(cmp_scale_rhs(x, y, f_b))),
                );
            }
        };
    }
    match op {
        DecimalCmpOp::Eq => run_chunk!(Ordering::is_eq),
        DecimalCmpOp::NotEq => run_chunk!(Ordering::is_ne),
        DecimalCmpOp::Lt => run_chunk!(Ordering::is_lt),
        DecimalCmpOp::Lte => run_chunk!(Ordering::is_le),
        DecimalCmpOp::Gt | DecimalCmpOp::Gte => unreachable!(),
    }
}

/// Fused comparison for mixed-width or differently-scaled decimals.
/// Parameterized only by the 3 calculation widths `T in {i64, i128, i256}`
/// (3 instantiations instead of 27 x 6 = 162), borrowing slices zero-copy when
/// an operand's storage already matches `T` and converting mixed widths in
/// L1-resident chunks.
fn eval_general<T: DecimalSliceExt>(
    lhs: &Value<AnyType>,
    rhs: &Value<AnyType>,
    f_a: T,
    f_b: T,
    op: DecimalCmpOp,
) -> Value<AnyType> {
    match (lhs, rhs) {
        (Value::Scalar(a), Value::Scalar(b)) => {
            let av = decimal_scalar_as::<T>(a);
            let bv = decimal_scalar_as::<T>(b);
            Value::Scalar(Scalar::Boolean(op.is(cmp_general_ord(av, bv, f_a, f_b))))
        }
        (Value::Column(a), Value::Scalar(b)) => {
            let num_rows = a.len();
            let same_a = T::column_slice(a);
            let bv = decimal_scalar_as::<T>(b);
            if let Some(sa) = same_a {
                let out = if f_a == f_b {
                    Bitmap::collect_bool(num_rows, |i| {
                        op.is(unsafe { *sa.get_unchecked(i) }.cmp(&bv))
                    })
                } else if f_b == T::one() {
                    Bitmap::collect_bool(num_rows, |i| {
                        op.is(cmp_scale_lhs(unsafe { *sa.get_unchecked(i) }, bv, f_a))
                    })
                } else {
                    Bitmap::collect_bool(num_rows, |i| {
                        op.is(cmp_scale_rhs(unsafe { *sa.get_unchecked(i) }, bv, f_b))
                    })
                };
                return Value::Column(Column::Boolean(out));
            }
            let mut out = MutableBitmap::with_capacity(num_rows);
            let mut buf_a = [T::zero(); DECIMAL_CHUNK_LEN];
            let mut start = 0;
            while start < num_rows {
                let len = (num_rows - start).min(DECIMAL_CHUNK_LEN);
                let sa = fill_decimal_chunk::<T>(a, None, start, len, &mut buf_a);
                out.extend_from_trusted_len_iter(
                    sa.iter().map(|&x| op.is(cmp_general_ord(x, bv, f_a, f_b))),
                );
                start += len;
            }
            Value::Column(Column::Boolean(out.into()))
        }
        (Value::Scalar(a), Value::Column(b)) => {
            let num_rows = b.len();
            let same_b = T::column_slice(b);
            let av = decimal_scalar_as::<T>(a);
            if let Some(sb) = same_b {
                let out = if f_a == f_b {
                    Bitmap::collect_bool(num_rows, |i| {
                        op.is(av.cmp(unsafe { sb.get_unchecked(i) }))
                    })
                } else if f_b == T::one() {
                    Bitmap::collect_bool(num_rows, |i| {
                        op.is(cmp_scale_lhs(av, unsafe { *sb.get_unchecked(i) }, f_a))
                    })
                } else {
                    Bitmap::collect_bool(num_rows, |i| {
                        op.is(cmp_scale_rhs(av, unsafe { *sb.get_unchecked(i) }, f_b))
                    })
                };
                return Value::Column(Column::Boolean(out));
            }
            let mut out = MutableBitmap::with_capacity(num_rows);
            let mut buf_b = [T::zero(); DECIMAL_CHUNK_LEN];
            let mut start = 0;
            while start < num_rows {
                let len = (num_rows - start).min(DECIMAL_CHUNK_LEN);
                let sb = fill_decimal_chunk::<T>(b, None, start, len, &mut buf_b);
                out.extend_from_trusted_len_iter(
                    sb.iter().map(|&y| op.is(cmp_general_ord(av, y, f_a, f_b))),
                );
                start += len;
            }
            Value::Column(Column::Boolean(out.into()))
        }
        (Value::Column(a), Value::Column(b)) => {
            let num_rows = a.len();
            let same_a = T::column_slice(a);
            let same_b = T::column_slice(b);
            if let (Some(sa), Some(sb)) = (same_a, same_b) {
                return Value::Column(Column::Boolean(eval_general_slices(sa, sb, f_a, f_b, op)));
            }
            let mut out = MutableBitmap::with_capacity(num_rows);
            let mut buf_a = [T::zero(); DECIMAL_CHUNK_LEN];
            let mut buf_b = [T::zero(); DECIMAL_CHUNK_LEN];
            let mut start = 0;
            while start < num_rows {
                let len = (num_rows - start).min(DECIMAL_CHUNK_LEN);
                let sa = fill_decimal_chunk::<T>(a, same_a, start, len, &mut buf_a);
                let sb = fill_decimal_chunk::<T>(b, same_b, start, len, &mut buf_b);
                extend_general_chunk(&mut out, sa, sb, f_a, f_b, op);
                start += len;
            }
            Value::Column(Column::Boolean(out.into()))
        }
    }
}

#[derive(Clone, Copy)]
struct DecimalCmp {
    op: DecimalCmpOp,
}

impl ScalarFunction for DecimalCmp {
    fn eval(&self, args: &[Value<AnyType>], _ctx: &mut EvalContext) -> Value<AnyType> {
        let a = &args[0];
        let b = &args[1];
        let (a_type, _) = DecimalDataType::from_value(a).unwrap();
        let (b_type, _) = DecimalDataType::from_value(b).unwrap();
        let size_calc = calc_size(&a_type.size(), &b_type.size());
        let calc_type = DecimalDataType::from(size_calc);
        let scale_a = size_calc.scale() - a_type.scale();
        let scale_b = size_calc.scale() - b_type.scale();

        // Hot path: equal width and equal scale (including all Decimal64/128/256 self-comparisons).
        if scale_a == scale_b {
            match (a_type, b_type) {
                (DecimalDataType::Decimal64(_), DecimalDataType::Decimal64(_)) => {
                    return eval_same_scale::<i64>(a, b, self.op);
                }
                (DecimalDataType::Decimal128(_), DecimalDataType::Decimal128(_)) => {
                    return eval_same_scale::<i128>(a, b, self.op);
                }
                (DecimalDataType::Decimal256(_), DecimalDataType::Decimal256(_)) => {
                    return eval_same_scale::<i256>(a, b, self.op);
                }
                _ => {}
            }
        }

        // Canonicalize Gt/Gte by swapping operands into Lt/Lte.
        let (a, b, scale_a, scale_b, op) = match self.op {
            DecimalCmpOp::Gt => (b, a, scale_b, scale_a, DecimalCmpOp::Lt),
            DecimalCmpOp::Gte => (b, a, scale_b, scale_a, DecimalCmpOp::Lte),
            other => (a, b, scale_a, scale_b, other),
        };

        match calc_type {
            DecimalDataType::Decimal64(_) => {
                eval_general::<i64>(a, b, i64::e(scale_a), i64::e(scale_b), op)
            }
            DecimalDataType::Decimal128(_) => {
                eval_general::<i128>(a, b, i128::e(scale_a), i128::e(scale_b), op)
            }
            DecimalDataType::Decimal256(_) => {
                eval_general::<i256>(a, b, i256::e(scale_a), i256::e(scale_b), op)
            }
        }
    }
}

fn calc_size(a: &DecimalSize, b: &DecimalSize) -> DecimalSize {
    let scale = a.scale().max(b.scale());
    let precision = a.leading_digits().max(b.leading_digits()) + scale;

    // if the args both are Decimal128, we need to clamp the precision to 38
    let precision = if a.precision() <= i128::MAX_PRECISION && b.precision() <= i128::MAX_PRECISION
    {
        precision.min(i128::MAX_PRECISION)
    } else {
        precision.min(i256::MAX_PRECISION)
    };

    DecimalSize::new(precision, scale).unwrap()
}

pub fn register_decimal_compare(registry: &mut FunctionRegistry) {
    register_decimal_compare_op(
        registry,
        DecimalCmpOp::Eq,
        Arc::new(DecimalEqualityStat { not_eq: false }),
    );
    register_decimal_compare_op(
        registry,
        DecimalCmpOp::NotEq,
        Arc::new(DecimalEqualityStat { not_eq: true }),
    );
    register_decimal_compare_op(
        registry,
        DecimalCmpOp::Lt,
        Arc::new(DecimalRangeStat::<LtOp>::default()),
    );
    register_decimal_compare_op(
        registry,
        DecimalCmpOp::Gt,
        Arc::new(DecimalRangeStat::<GtOp>::default()),
    );
    register_decimal_compare_op(
        registry,
        DecimalCmpOp::Lte,
        Arc::new(DecimalRangeStat::<LteOp>::default()),
    );
    register_decimal_compare_op(
        registry,
        DecimalCmpOp::Gte,
        Arc::new(DecimalRangeStat::<GteOp>::default()),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_stat_compare_keeps_large_adjacent_values_distinct() {
        let size = DecimalSize::new(38, 0).unwrap();
        let value = "10000000000000000000000000000000000000"
            .parse::<i128>()
            .unwrap();
        let left = DecimalStatValue::from_scalar(DecimalScalar::Decimal128(value, size));
        let right = DecimalStatValue::from_scalar(DecimalScalar::Decimal128(value + 1, size));

        assert_eq!(left.value.as_f64(), right.value.as_f64());
        assert_eq!(left.cmp_exact(&right), Some(Ordering::Less));
    }

    #[test]
    fn decimal_stat_compare_aligns_scale_exactly() {
        let one = DecimalStatValue::from_scalar(DecimalScalar::Decimal64(
            1,
            DecimalSize::new(1, 0).unwrap(),
        ));
        let one_scaled = DecimalStatValue::from_scalar(DecimalScalar::Decimal64(
            100,
            DecimalSize::new(3, 2).unwrap(),
        ));

        assert_eq!(one.cmp_exact(&one_scaled), Some(Ordering::Equal));
    }

    #[test]
    fn decimal_stat_compare_returns_none_when_scale_alignment_overflows() {
        let large = DecimalStatValue::from_scalar(DecimalScalar::Decimal256(
            i256::DECIMAL_MAX,
            DecimalSize::new(76, 0).unwrap(),
        ));
        let smaller = DecimalStatValue::from_scalar(DecimalScalar::Decimal256(
            i256::DECIMAL_MAX,
            DecimalSize::new(76, 1).unwrap(),
        ));

        assert!(large.scaled_value(1).is_none());
        assert_eq!(large.cmp_exact(&smaller), None);
    }
}
