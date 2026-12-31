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

use std::borrow::Cow;
use std::sync::Arc;

use databend_common_column::types::timestamp_tz;
use databend_common_expression::AutoCastRules;
use databend_common_expression::Column;
use databend_common_expression::Domain;
use databend_common_expression::EvalContext;
use databend_common_expression::Function;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionEval;
use databend_common_expression::FunctionFactory;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::FunctionSignature;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarFunction;
use databend_common_expression::ScalarRef;
use databend_common_expression::SimpleDomainCmp;
use databend_common_expression::Value;
use databend_common_expression::auto_cast_rules::is_variant_auto_cast_target;
use databend_common_expression::domain_evaluator;
use databend_common_expression::scalar_evaluator;
use databend_common_expression::type_check::common_super_type;
use databend_common_expression::types::boolean::BooleanDomain;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::types::*;
use databend_common_expression::with_decimal_type;
use databend_common_expression::with_number_mapped_type;
use databend_common_expression::with_number_type;
use databend_common_hashtable::HashtableKeyable;
use databend_common_hashtable::KeysRef;
use databend_common_hashtable::StackHashSet;

const ALL_FALSE_DOMAIN: Domain = Domain::Boolean(BooleanDomain {
    has_false: true,
    has_true: false,
});

pub fn register(registry: &mut FunctionRegistry) {
    registry.register_aliases("contains", &["array_contains"]);

    let auto_cast_rules = registry.get_auto_cast_rules("contains").to_vec();
    let factory = FunctionFactory::Closure(Box::new(move |params, args_type: &[DataType]| {
        if !params.is_empty() || args_type.len() != 2 {
            return None;
        }
        create_array_contains(&args_type[0], &args_type[1], &auto_cast_rules)
    }));
    registry.register_function_factory("contains", factory);
}

fn unwrap_agg_state(ty: &DataType) -> &DataType {
    match ty {
        DataType::AggregateState(state) => state.physical_type(),
        other => other,
    }
}

fn maybe_nullable(ty: DataType, is_nullable: bool) -> DataType {
    if is_nullable { ty.wrap_nullable() } else { ty }
}

fn create_array_contains(
    left_ty: &DataType,
    right_ty: &DataType,
    auto_cast_rules: AutoCastRules<'_>,
) -> Option<Arc<Function>> {
    let left_ty = unwrap_agg_state(left_ty);
    let right_ty = unwrap_agg_state(right_ty);
    let left_outer_nullable = left_ty.is_nullable();

    match left_ty.remove_nullable() {
        DataType::EmptyArray => {
            let has_nullable = left_outer_nullable || right_ty.is_nullable_or_null();
            let right_base = if *right_ty == DataType::Null {
                DataType::Boolean
            } else {
                right_ty.remove_nullable()
            };
            let signature = FunctionSignature {
                name: "contains".to_string(),
                args_type: vec![DataType::EmptyArray, right_base],
                return_type: DataType::Boolean,
            };
            Some(Arc::new(Function::with_passthrough_nullable(
                signature,
                domain_evaluator(|_, _| FunctionDomain::Domain(ALL_FALSE_DOMAIN)),
                scalar_evaluator(|_, _| Value::Scalar(Scalar::Boolean(false))),
                None,
                has_nullable,
            )))
        }
        DataType::Array(elem_ty) if !elem_ty.is_nullable_or_null() => {
            let (target_base, right_requires_nullable) = if *right_ty == DataType::Null {
                ((*elem_ty).clone(), true)
            } else {
                resolve_common_base_type(&elem_ty, right_ty, auto_cast_rules)?
            };
            // The former generic overload did not propagate NULL for element types that
            // are not handled by a typed kernel (for example Binary, Tuple, and nested
            // Array). Keep that behavior while retaining passthrough nullability for the
            // original typed overloads.
            let has_nullable = left_outer_nullable
                || (supports_passthrough_nullable(&target_base)
                    && (right_ty.is_nullable() || right_requires_nullable));
            let typed_kernel = supports_passthrough_nullable(&target_base);
            let signature = if typed_kernel {
                FunctionSignature {
                    name: "contains".to_string(),
                    args_type: vec![
                        DataType::Array(Box::new(target_base.clone())),
                        target_base.clone(),
                    ],
                    return_type: DataType::Boolean,
                }
            } else {
                FunctionSignature {
                    name: "contains".to_string(),
                    args_type: vec![
                        maybe_nullable(
                            DataType::Array(Box::new(target_base.clone())),
                            left_outer_nullable,
                        ),
                        maybe_nullable(
                            target_base.clone(),
                            right_ty.is_nullable() || right_requires_nullable,
                        ),
                    ],
                    return_type: DataType::Boolean,
                }
            };
            let function = if typed_kernel {
                Function::with_passthrough_nullable(
                    signature,
                    domain_evaluator(calc_contains_domain),
                    build_eval(&target_base),
                    None,
                    has_nullable,
                )
            } else {
                Function {
                    signature,
                    eval: FunctionEval::Scalar {
                        calc_domain: domain_evaluator(calc_contains_domain),
                        eval: build_eval(&target_base),
                        derive_stat: None,
                    },
                }
            };
            Some(Arc::new(function))
        }
        DataType::Array(elem_ty) => {
            let (target_base, left_elem_sig, right_sig) = if *elem_ty == DataType::Null
                && *right_ty == DataType::Null
            {
                (DataType::Null, DataType::Null, DataType::Null)
            } else {
                let (target_base, right_requires_nullable) = if *elem_ty == DataType::Null {
                    (right_ty.remove_nullable(), false)
                } else if *right_ty == DataType::Null {
                    (elem_ty.remove_nullable(), true)
                } else {
                    resolve_common_base_type(&elem_ty.remove_nullable(), right_ty, auto_cast_rules)?
                };
                let right_is_nullable = right_ty.is_nullable_or_null() || right_requires_nullable;
                (
                    target_base.clone(),
                    target_base.clone().wrap_nullable(),
                    maybe_nullable(target_base, right_is_nullable),
                )
            };
            let left_sig = maybe_nullable(
                DataType::Array(Box::new(left_elem_sig)),
                left_outer_nullable,
            );
            let signature = FunctionSignature {
                name: "contains".to_string(),
                args_type: vec![left_sig, right_sig],
                return_type: DataType::Boolean,
            };
            Some(Arc::new(Function {
                signature,
                eval: FunctionEval::Scalar {
                    calc_domain: domain_evaluator(calc_contains_domain),
                    eval: build_eval(&target_base),
                    derive_stat: None,
                },
            }))
        }
        _ => None,
    }
}

/// Resolves the common non-nullable element type for `(elem_base, right_base)`,
/// returning `(target_base, right_requires_nullable)`.
fn resolve_common_base_type(
    elem_base: &DataType,
    right_base: &DataType,
    auto_cast_rules: AutoCastRules<'_>,
) -> Option<(DataType, bool)> {
    if elem_base == right_base {
        return Some((elem_base.clone(), false));
    }
    if right_base.remove_nullable() == DataType::Variant {
        if is_variant_auto_cast_target(elem_base) {
            return Some((elem_base.clone(), true));
        }
        if matches!(elem_base, DataType::Decimal(_)) {
            return Some((DataType::Number(NumberDataType::Float64), true));
        }
        return None;
    }
    let target = match (elem_base, right_base.remove_nullable()) {
        (DataType::Number(NumberDataType::Float32), DataType::Decimal(_))
        | (DataType::Decimal(_), DataType::Number(NumberDataType::Float32)) => {
            DataType::Number(NumberDataType::Float64)
        }
        (DataType::Decimal(left), DataType::Decimal(right)) => {
            let scale = left.scale().max(right.scale());
            let precision = scale + left.leading_digits().max(right.leading_digits());
            if precision > i128::MAX_PRECISION {
                DataType::Decimal(DecimalSize::new(precision, scale).ok()?)
            } else {
                common_super_type(elem_base.clone(), right_base.clone(), auto_cast_rules)?
            }
        }
        _ => common_super_type(elem_base.clone(), right_base.clone(), auto_cast_rules)?,
    };
    let right_requires_nullable = target.is_nullable();
    Some((target.remove_nullable().clone(), right_requires_nullable))
}

fn supports_passthrough_nullable(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Number(_)
            | DataType::Decimal(_)
            | DataType::String
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampTz
            | DataType::TimestampNtz
            | DataType::Boolean
    )
}

fn calc_contains_domain(_: &FunctionContext, domains: &[Domain]) -> FunctionDomain<AnyType> {
    let [lhs_dom, rhs_dom] = domains else {
        return FunctionDomain::Full;
    };
    let arr_dom = match lhs_dom {
        Domain::Nullable(NullableDomain { value: None, .. }) => {
            return FunctionDomain::Domain(ALL_FALSE_DOMAIN);
        }
        Domain::Nullable(NullableDomain {
            value: Some(inner), ..
        }) => inner.as_ref(),
        other => other,
    };
    let elem_dom = match arr_dom {
        Domain::Array(None) => return FunctionDomain::Domain(ALL_FALSE_DOMAIN),
        Domain::Array(Some(elem)) => elem.as_ref(),
        _ => return FunctionDomain::Full,
    };
    let (elem_has_null, elem_val_dom) = split_nullable_domain(elem_dom);
    let (rhs_has_null, rhs_val_dom) = split_nullable_domain(rhs_dom);

    let null_can_match = elem_has_null && rhs_has_null;
    let val_can_match = matches!(
        (elem_val_dom, rhs_val_dom),
        (Some(ev), Some(rv)) if domain_can_match_non_null(ev, rv)
    );
    if !null_can_match && !val_can_match {
        FunctionDomain::Domain(ALL_FALSE_DOMAIN)
    } else {
        FunctionDomain::Full
    }
}

fn split_nullable_domain(domain: &Domain) -> (bool, Option<&Domain>) {
    match domain {
        Domain::Nullable(NullableDomain { has_null, value }) => (*has_null, value.as_deref()),
        other => (false, Some(other)),
    }
}

fn domain_can_match_non_null(elem_dom: &Domain, rhs_dom: &Domain) -> bool {
    let is_possible = |fd: FunctionDomain<BooleanType>| {
        !matches!(
            fd,
            FunctionDomain::Domain(BooleanDomain {
                has_true: false,
                ..
            })
        )
    };
    match (elem_dom, rhs_dom) {
        (Domain::Number(l), Domain::Number(r)) => with_number_type!(|T| match (l, r) {
            (NumberDomain::T(l), NumberDomain::T(r)) => is_possible(l.domain_contains(r)),
            _ => true,
        }),
        (Domain::Decimal(l), Domain::Decimal(r)) => with_decimal_type!(|T| match (l, r) {
            (DecimalDomain::T(l, _), DecimalDomain::T(r, _)) => is_possible(l.domain_contains(r)),
            _ => true,
        }),
        (Domain::String(l), Domain::String(r)) => is_possible(l.domain_contains(r)),
        (Domain::Date(l), Domain::Date(r)) => is_possible(l.domain_contains(r)),
        (Domain::Timestamp(l), Domain::Timestamp(r)) => is_possible(l.domain_contains(r)),
        (Domain::TimestampTz(l), Domain::TimestampTz(r)) => is_possible(l.domain_contains(r)),
        (Domain::TimestampNtz(l), Domain::TimestampNtz(r)) => is_possible(l.domain_contains(r)),
        (Domain::Interval(l), Domain::Interval(r)) => is_possible(l.domain_contains(r)),
        (Domain::Boolean(l), Domain::Boolean(r)) => {
            (l.has_false && r.has_false) || (l.has_true && r.has_true)
        }
        (Domain::Tuple(ls), Domain::Tuple(rs)) if ls.len() == rs.len() => {
            ls.iter().zip(rs).all(|(l, r)| {
                let (l_null, l_val) = split_nullable_domain(l);
                let (r_null, r_val) = split_nullable_domain(r);
                (l_null && r_null)
                    || matches!((l_val, r_val), (Some(lv), Some(rv)) if domain_can_match_non_null(lv, rv))
            })
        }
        _ => true,
    }
}

trait ContainsElem: AccessType {
    type Key: HashtableKeyable;

    fn to_key(val: Self::ScalarRef<'_>) -> Self::Key;
}

impl<N: Number + HashtableKeyable> ContainsElem for NumberType<N> {
    type Key = N;
    #[inline(always)]
    fn to_key(val: N) -> N {
        val
    }
}

impl<D: Decimal + HashtableKeyable> ContainsElem for DecimalType<D> {
    type Key = D;
    #[inline(always)]
    fn to_key(val: D) -> D {
        val
    }
}

macro_rules! impl_contains_elem {
    ($($ty:ty => |$v:ident: $ref_ty:ty| -> $key:ty { $expr:expr }),+ $(,)?) => {
        $(
            impl ContainsElem for $ty {
                type Key = $key;
                #[inline(always)]
                fn to_key($v: $ref_ty) -> $key {
                    $expr
                }
            }
        )+
    };
}

impl_contains_elem! {
    DateType => |v: i32| -> i32 { v },
    TimestampType => |v: i64| -> i64 { v },
    TimestampNtzType => |v: i64| -> i64 { v },
    TimestampTzType => |v: timestamp_tz| -> i64 { v.timestamp() },
    BooleanType => |v: bool| -> u8 { v as u8 },
    StringType => |v: &str| -> KeysRef { KeysRef::create(v.as_ptr() as usize, v.len()) },
    BinaryType => |v: &[u8]| -> KeysRef { KeysRef::create(v.as_ptr() as usize, v.len()) },
}

fn build_eval(target_base: &DataType) -> Box<dyn ScalarFunction> {
    match target_base {
        DataType::Number(num_ty) => with_number_mapped_type!(|NUM| match num_ty {
            NumberDataType::NUM => scalar_evaluator(|a, c| eval_typed::<NumberType<NUM>>(a, c)),
        }),
        DataType::Decimal(size) => match DecimalDataKind::from(*size) {
            DecimalDataKind::Decimal64 => {
                scalar_evaluator(|a, c| eval_typed::<Decimal64Type>(a, c))
            }
            DecimalDataKind::Decimal128 => {
                scalar_evaluator(|a, c| eval_typed::<Decimal128Type>(a, c))
            }
            DecimalDataKind::Decimal256 => {
                scalar_evaluator(|a, c| eval_typed::<Decimal256Type>(a, c))
            }
        },
        DataType::String => scalar_evaluator(|a, c| eval_typed::<StringType>(a, c)),
        DataType::Binary => scalar_evaluator(|a, c| eval_typed::<BinaryType>(a, c)),
        DataType::Date => scalar_evaluator(|a, c| eval_typed::<DateType>(a, c)),
        DataType::Timestamp => scalar_evaluator(|a, c| eval_typed::<TimestampType>(a, c)),
        DataType::TimestampNtz => scalar_evaluator(|a, c| eval_typed::<TimestampNtzType>(a, c)),
        DataType::TimestampTz => scalar_evaluator(|a, c| eval_typed::<TimestampTzType>(a, c)),
        DataType::Boolean => scalar_evaluator(|a, c| eval_typed::<BooleanType>(a, c)),
        _ => scalar_evaluator(|a, c| eval_generic(a, c)),
    }
}

enum LhsArray<'a> {
    Scalar(&'a Column),
    Column(&'a ArrayColumn<AnyType>),
}

fn unwrap_outer_nullable(arg: &Value<AnyType>) -> Option<(Option<&Bitmap>, LhsArray<'_>)> {
    match arg {
        Value::Scalar(Scalar::Null) => None,
        Value::Scalar(Scalar::Array(col)) => Some((None, LhsArray::Scalar(col))),
        Value::Column(Column::Nullable(nc)) => {
            if nc.validity().true_count() == 0 {
                return None;
            }
            let Column::Array(arr) = nc.column() else {
                unreachable!("nullable array argument expects an inner array column");
            };
            let outer_val = (nc.validity().null_count() > 0).then_some(nc.validity());
            Some((outer_val, LhsArray::Column(arr)))
        }
        Value::Column(Column::Array(arr)) => Some((None, LhsArray::Column(arr))),
        _ => unreachable!("contains expects an array first argument"),
    }
}

fn unwrap_nullable_col(col: &Column) -> (&Column, Option<&Bitmap>) {
    match col {
        Column::Nullable(nc) => (
            nc.column(),
            (nc.validity().null_count() > 0).then_some(nc.validity()),
        ),
        other => (other, None),
    }
}

/// Active-row filter combining `ctx.validity` and optional outer-array validity.
/// Returns `Err(())` when every row is inactive/null so callers can return `false` early.
fn effective_active_rows<'a>(
    ctx: &'a EvalContext<'_>,
    outer_validity: Option<&'a Bitmap>,
) -> Result<Option<Cow<'a, Bitmap>>, ()> {
    let active = match (ctx.validity.as_ref(), outer_validity) {
        (Some(cv), Some(ov)) => {
            if cv.true_count() == 0 || ov.true_count() == 0 {
                return Err(());
            }
            let merged = cv & ov;
            if merged.true_count() == 0 {
                return Err(());
            }
            (merged.null_count() > 0).then_some(Cow::Owned(merged))
        }
        (Some(v), None) | (None, Some(v)) => {
            if v.true_count() == 0 {
                return Err(());
            }
            (v.null_count() > 0).then_some(Cow::Borrowed(v))
        }
        (None, None) => None,
    };
    Ok(active)
}

#[inline(always)]
fn is_active(validity: Option<&Bitmap>, row: usize) -> bool {
    validity.is_none_or(|v| v.get_bit(row))
}

fn eval_typed<T: ContainsElem>(args: &[Value<AnyType>], ctx: &EvalContext<'_>) -> Value<AnyType> {
    let Some((outer_validity, lhs)) = unwrap_outer_nullable(&args[0]) else {
        return Value::Scalar(Scalar::Boolean(false));
    };
    match lhs {
        LhsArray::Scalar(raw_elems) => eval_typed_scalar_lhs::<T>(raw_elems, &args[1], ctx),
        LhsArray::Column(arr_col) => {
            eval_typed_column_lhs::<T>(arr_col, outer_validity, &args[1], ctx)
        }
    }
}

fn eval_typed_scalar_lhs<T: ContainsElem>(
    raw_elems: &Column,
    rhs: &Value<AnyType>,
    ctx: &EvalContext<'_>,
) -> Value<AnyType> {
    let (inner_elems, elem_val) = unwrap_nullable_col(raw_elems);
    let elems = T::try_downcast_column(inner_elems).unwrap();
    let total_len = T::column_len(&elems);
    if total_len == 0 {
        return Value::Scalar(Scalar::Boolean(false));
    }
    let null_count = elem_val.map_or(0, Bitmap::null_count);
    let has_null = null_count > 0;
    let non_null_len = total_len - null_count;

    let scan_val = |target: T::ScalarRef<'_>| {
        non_null_len > 0
            && T::iter_column(&elems)
                .enumerate()
                .any(|(i, v)| is_active(elem_val, i) && T::equal(v, target.clone()))
    };

    match rhs {
        Value::Scalar(Scalar::Null) => Value::Scalar(Scalar::Boolean(has_null)),
        Value::Scalar(s) => {
            let target = T::try_downcast_scalar(&s.as_ref()).unwrap();
            Value::Scalar(Scalar::Boolean(scan_val(target)))
        }
        Value::Column(raw_rhs) => {
            let (inner_rhs, rhs_val) = unwrap_nullable_col(raw_rhs);
            let rhs_col = T::try_downcast_column(inner_rhs).unwrap();
            let col_len = T::column_len(&rhs_col);
            if col_len == 0 {
                return Value::Scalar(Scalar::Boolean(false));
            }
            if rhs_val.is_some_and(|rv| rv.true_count() == 0) {
                return Value::Scalar(Scalar::Boolean(has_null));
            }
            if non_null_len == 0 {
                return match rhs_val {
                    Some(rv) if has_null => Value::Column(Column::Boolean(!rv)),
                    _ => Value::Scalar(Scalar::Boolean(false)),
                };
            }
            let Ok(active) = effective_active_rows(ctx, None) else {
                return Value::Scalar(Scalar::Boolean(false));
            };
            let active = active.as_deref();
            let at_most_one_probe = col_len <= 1
                || active.is_some_and(|av| av.true_count() <= 1)
                || rhs_val.is_some_and(|rv| rv.true_count() <= 1);
            if non_null_len == 1 || at_most_one_probe {
                return Value::Column(Column::Boolean(eval_rhs_column::<T>(
                    &rhs_col, rhs_val, active, has_null, scan_val,
                )));
            }

            let mut set = StackHashSet::<T::Key, 128>::with_capacity(non_null_len);
            for (i, val) in T::iter_column(&elems).enumerate() {
                if is_active(elem_val, i) {
                    let _ = set.set_insert(T::to_key(val));
                }
            }
            Value::Column(Column::Boolean(eval_rhs_column::<T>(
                &rhs_col,
                rhs_val,
                active,
                has_null,
                |c| set.contains(&T::to_key(c)),
            )))
        }
    }
}

fn eval_rhs_column<T: AccessType>(
    col: &T::Column,
    rhs_val: Option<&Bitmap>,
    active: Option<&Bitmap>,
    has_null: bool,
    mut pred: impl FnMut(T::ScalarRef<'_>) -> bool,
) -> Bitmap {
    match (rhs_val, active) {
        (None, None) => BooleanType::column_from_iter(T::iter_column(col).map(pred), &[]),
        _ => BooleanType::column_from_iter(
            T::iter_column(col).enumerate().map(|(r, c)| {
                is_active(active, r)
                    && if is_active(rhs_val, r) {
                        pred(c)
                    } else {
                        has_null
                    }
            }),
            &[],
        ),
    }
}

fn eval_typed_column_lhs<T: ContainsElem>(
    arr_col: &ArrayColumn<AnyType>,
    outer_validity: Option<&Bitmap>,
    rhs: &Value<AnyType>,
    ctx: &EvalContext<'_>,
) -> Value<AnyType> {
    if arr_col.len() == 0 || arr_col.values().len() == 0 {
        return Value::Scalar(Scalar::Boolean(false));
    }
    let Ok(active) = effective_active_rows(ctx, outer_validity) else {
        return Value::Scalar(Scalar::Boolean(false));
    };
    let active = active.as_deref();
    let (inner_vals, elem_val) = unwrap_nullable_col(arr_col.values());
    if matches!(rhs, Value::Scalar(Scalar::Null)) && elem_val.is_none() {
        return Value::Scalar(Scalar::Boolean(false));
    }
    let vals = T::try_downcast_column(inner_vals).unwrap();
    let offsets = arr_col.offsets().as_slice();
    assert!(offsets.last().copied().unwrap_or(0) as usize <= T::column_len(&vals));

    let row_contains = |row: usize, needle: Option<T::ScalarRef<'_>>| -> bool {
        if !is_active(active, row) {
            return false;
        }
        let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
        match needle {
            None => elem_val.is_some_and(|ev| (start..end).any(|i| !ev.get_bit(i))),
            Some(c) => (start..end).any(|i| {
                is_active(elem_val, i)
                    && T::equal(unsafe { T::index_column_unchecked(&vals, i) }, c.clone())
            }),
        }
    };

    let bitmap = match rhs {
        Value::Scalar(Scalar::Null) => {
            BooleanType::column_from_iter((0..arr_col.len()).map(|r| row_contains(r, None)), &[])
        }
        Value::Scalar(s) => {
            let target = T::try_downcast_scalar(&s.as_ref()).unwrap();
            BooleanType::column_from_iter(
                (0..arr_col.len()).map(|r| row_contains(r, Some(target.clone()))),
                &[],
            )
        }
        Value::Column(raw_rhs) => {
            let (inner_rhs, rhs_val) = unwrap_nullable_col(raw_rhs);
            let rhs_col = T::try_downcast_column(inner_rhs).unwrap();
            BooleanType::column_from_iter(
                T::iter_column(&rhs_col)
                    .enumerate()
                    .map(|(r, c)| row_contains(r, is_active(rhs_val, r).then_some(c))),
                &[],
            )
        }
    };
    Value::Column(Column::Boolean(bitmap))
}

fn eval_generic(args: &[Value<AnyType>], ctx: &EvalContext<'_>) -> Value<AnyType> {
    let Some((outer_validity, lhs)) = unwrap_outer_nullable(&args[0]) else {
        return Value::Scalar(Scalar::Boolean(false));
    };
    match (lhs, &args[1]) {
        (LhsArray::Scalar(elems), Value::Scalar(s)) => {
            let target = s.as_ref();
            Value::Scalar(Scalar::Boolean(elems.iter().any(|v| v == target)))
        }
        (LhsArray::Scalar(elems), Value::Column(col)) => {
            if elems.len() == 0 || col.len() == 0 {
                return Value::Scalar(Scalar::Boolean(false));
            }
            let Ok(active) = effective_active_rows(ctx, None) else {
                return Value::Scalar(Scalar::Boolean(false));
            };
            let active = active.as_deref();
            let bitmap = BooleanType::column_from_iter(
                col.iter()
                    .enumerate()
                    .map(|(r, c)| is_active(active, r) && elems.iter().any(|v| v == c)),
                &[],
            );
            Value::Column(Column::Boolean(bitmap))
        }
        (LhsArray::Column(arr_col), rhs) => {
            if arr_col.len() == 0 || arr_col.values().len() == 0 {
                return Value::Scalar(Scalar::Boolean(false));
            }
            let Ok(active) = effective_active_rows(ctx, outer_validity) else {
                return Value::Scalar(Scalar::Boolean(false));
            };
            let active = active.as_deref();
            let offsets = arr_col.offsets().as_slice();
            let vals = arr_col.values();
            assert!(offsets.last().copied().unwrap_or(0) as usize <= vals.len());
            let row_has = |r: usize, target: ScalarRef<'_>| {
                is_active(active, r) && {
                    let (s, e) = (offsets[r] as usize, offsets[r + 1] as usize);
                    (s..e).any(|i| unsafe { vals.index_unchecked(i) } == target)
                }
            };
            let bitmap = match rhs {
                Value::Scalar(s) => {
                    let target = s.as_ref();
                    BooleanType::column_from_iter(
                        (0..arr_col.len()).map(|r| row_has(r, target.clone())),
                        &[],
                    )
                }
                Value::Column(col) => BooleanType::column_from_iter(
                    col.iter().enumerate().map(|(r, c)| row_has(r, c)),
                    &[],
                ),
            };
            Value::Column(Column::Boolean(bitmap))
        }
    }
}
