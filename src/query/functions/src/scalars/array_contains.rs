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

use std::sync::Arc;

use databend_common_column::types::timestamp_tz;
use databend_common_expression::AutoCastRules;
use databend_common_expression::Column;
use databend_common_expression::Domain;
use databend_common_expression::Function;
use databend_common_expression::FunctionDomain;
use databend_common_expression::FunctionEval;
use databend_common_expression::FunctionFactory;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::FunctionSignature;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::SimpleDomainCmp;
use databend_common_expression::Value;
use databend_common_expression::auto_cast_rules::is_variant_auto_cast_target;
use databend_common_expression::domain_evaluator;
use databend_common_expression::scalar_evaluator;
use databend_common_expression::type_check::can_auto_cast_to;
use databend_common_expression::type_check::common_super_type;
use databend_common_expression::types::boolean::BooleanDomain;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::types::*;
use databend_common_expression::utils::arrow::and_validities;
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

    match (left_ty.remove_nullable(), right_ty) {
        // With two untyped NULLs there is no element type to infer. The nullable
        // wrapper returns NULL before evaluating the empty-array kernel.
        (DataType::Null, DataType::Null) | (DataType::EmptyArray, _) => {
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
        (DataType::Array(elem_ty), _) => {
            let target = comparison_type(
                elem_ty.remove_nullable_ref(),
                right_ty.remove_nullable_ref(),
                auto_cast_rules,
            )?;
            let generic = target == DataType::Generic(0);
            let nullable = right_ty.is_nullable_or_null() || target.is_nullable();
            let target = target.remove_nullable();
            // Only the declared element type determines whether NULL is searchable.
            // Generic unification can make T0 nullable even for a non-nullable element.
            let search_null = elem_ty.is_nullable_or_null();
            let nullable_result = left_outer_nullable || (!search_null && nullable);
            let element = maybe_nullable(target.clone(), !generic && search_null);
            let signature = FunctionSignature {
                name: "contains".to_string(),
                args_type: vec![
                    maybe_nullable(DataType::Array(Box::new(element)), left_outer_nullable),
                    maybe_nullable(target.clone(), !generic && nullable),
                ],
                return_type: maybe_nullable(DataType::Boolean, nullable_result),
            };
            let kernel = typed_kernel(&target).unwrap_or(eval_generic);
            let eval = scalar_evaluator(move |args, ctx| {
                let (lhs, mut validity) = match &args[0] {
                    Value::Scalar(Scalar::Null) => return Value::Scalar(Scalar::Null),
                    Value::Scalar(Scalar::Array(col)) => (LhsArray::Scalar(col), None),
                    Value::Column(col) => {
                        let (Column::Array(arr), mask) = unwrap_nullable_col(col) else {
                            unreachable!("contains expects an array")
                        };
                        (LhsArray::Column(arr), mask.cloned())
                    }
                    _ => unreachable!("contains expects an array"),
                };
                if !search_null {
                    match &args[1] {
                        Value::Scalar(Scalar::Null) => return Value::Scalar(Scalar::Null),
                        Value::Column(col) => {
                            let (all_null, mask) = col.validity();
                            if all_null {
                                return Value::Scalar(Scalar::Null);
                            }
                            validity = and_validities(validity, mask.cloned());
                        }
                        _ => {}
                    }
                }
                if validity.as_ref().is_some_and(|mask| mask.true_count() == 0) {
                    return Value::Scalar(Scalar::Null);
                }
                let active = and_validities(ctx.validity.clone(), validity.clone());
                let result = kernel(lhs, &args[1], active.as_ref());
                if nullable_result {
                    result.wrap_nullable(validity)
                } else {
                    result
                }
            });
            Some(Arc::new(Function {
                signature,
                eval: FunctionEval::Scalar {
                    calc_domain: domain_evaluator(move |_, domains| {
                        calc_contains_domain(domains, search_null, nullable_result)
                    }),
                    eval,
                    derive_stat: None,
                },
            }))
        }
        _ => None,
    }
}

/// Specialize (Array(T0), T0) to the element type when the needle can bind
/// directly. Leave coercions that require generic unification to the binder.
fn comparison_type(
    elem: &DataType,
    needle: &DataType,
    rules: AutoCastRules<'_>,
) -> Option<DataType> {
    if typed_kernel(elem).is_none() {
        return Some(DataType::Generic(0));
    }
    if elem == needle || *needle == DataType::Null {
        return Some(elem.clone());
    }
    match (elem, needle) {
        (DataType::Decimal(left), DataType::Decimal(right)) => {
            // Do not cap the common precision at 38 when both inputs fit Decimal128.
            let scale = left.scale().max(right.scale());
            let precision = scale + left.leading_digits().max(right.leading_digits());
            Some(DataType::Decimal(DecimalSize::new(precision, scale).ok()?))
        }
        (DataType::Decimal(_), DataType::Variant) => {
            Some(DataType::Number(NumberDataType::Float64).wrap_nullable())
        }
        (_, DataType::Variant) if is_variant_auto_cast_target(elem) => Some(elem.wrap_nullable()),
        (DataType::Number(NumberDataType::Float32), DataType::Decimal(_))
        | (DataType::Decimal(_), DataType::Number(NumberDataType::Float32)) => {
            Some(DataType::Number(NumberDataType::Float64))
        }
        _ if can_auto_cast_to(needle, elem, rules, &[]) => Some(elem.clone()),
        _ => {
            let target = common_super_type(elem.clone(), needle.clone(), rules)?;
            if can_auto_cast_to(needle, &target, rules, &[])
                && can_auto_cast_to(elem, &target, rules, &[])
            {
                Some(target)
            } else {
                Some(DataType::Generic(0))
            }
        }
    }
}

fn calc_contains_domain(
    domains: &[Domain],
    search_null: bool,
    nullable_result: bool,
) -> FunctionDomain<AnyType> {
    let (array_null, array) = split_nullable_domain(&domains[0]);
    let (needle_null, needle) = split_nullable_domain(&domains[1]);
    let has_null = array_null || (!search_null && needle_null);
    let value = match array {
        None => None,
        _ if !search_null && needle.is_none() => None,
        Some(Domain::Array(None)) => Some(ALL_FALSE_DOMAIN),
        Some(Domain::Array(Some(element))) => {
            let (elem_null, elem) = split_nullable_domain(element);
            let can_match = (search_null && elem_null && needle_null)
                || matches!((elem, needle), (Some(l), Some(r)) if domain_can_match_non_null(l, r));
            Some(if can_match {
                Domain::full(&DataType::Boolean)
            } else {
                ALL_FALSE_DOMAIN
            })
        }
        _ => return FunctionDomain::Full,
    };
    if nullable_result {
        FunctionDomain::Domain(Domain::Nullable(NullableDomain {
            has_null,
            value: value.map(Box::new),
        }))
    } else {
        FunctionDomain::Domain(value.unwrap_or(ALL_FALSE_DOMAIN))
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

type Kernel = fn(LhsArray<'_>, &Value<AnyType>, Option<&Bitmap>) -> Value<AnyType>;

fn typed_kernel(target: &DataType) -> Option<Kernel> {
    Some(match target {
        DataType::Number(num_ty) => with_number_mapped_type!(|NUM| match num_ty {
            NumberDataType::NUM => eval_typed::<NumberType<NUM>>,
        }),
        DataType::Decimal(size) => match size.data_kind() {
            DecimalDataKind::Decimal64 => eval_typed::<Decimal64Type>,
            DecimalDataKind::Decimal128 => eval_typed::<Decimal128Type>,
            DecimalDataKind::Decimal256 => eval_typed::<Decimal256Type>,
        },
        DataType::String => eval_typed::<StringType>,
        DataType::Binary => eval_typed::<BinaryType>,
        DataType::Date => eval_typed::<DateType>,
        DataType::Timestamp => eval_typed::<TimestampType>,
        DataType::TimestampNtz => eval_typed::<TimestampNtzType>,
        DataType::TimestampTz => eval_typed::<TimestampTzType>,
        DataType::Boolean => eval_typed::<BooleanType>,
        _ => return None,
    })
}

enum LhsArray<'a> {
    Scalar(&'a Column),
    Column(&'a ArrayColumn<AnyType>),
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

#[inline(always)]
fn is_active(validity: Option<&Bitmap>, row: usize) -> bool {
    validity.is_none_or(|v| v.get_bit(row))
}

fn eval_typed<T: ContainsElem>(
    lhs: LhsArray<'_>,
    rhs: &Value<AnyType>,
    active: Option<&Bitmap>,
) -> Value<AnyType> {
    match lhs {
        LhsArray::Scalar(elems) => eval_typed_scalar_lhs::<T>(elems, rhs, active),
        LhsArray::Column(arr) => eval_typed_column_lhs::<T>(arr, rhs, active),
    }
}

fn eval_typed_scalar_lhs<T: ContainsElem>(
    raw_elems: &Column,
    rhs: &Value<AnyType>,
    active: Option<&Bitmap>,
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
    rhs: &Value<AnyType>,
    active: Option<&Bitmap>,
) -> Value<AnyType> {
    if arr_col.len() == 0 || arr_col.values().len() == 0 {
        return Value::Scalar(Scalar::Boolean(false));
    }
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

fn eval_generic(
    lhs: LhsArray<'_>,
    rhs: &Value<AnyType>,
    active: Option<&Bitmap>,
) -> Value<AnyType> {
    match (lhs, rhs) {
        (LhsArray::Scalar(elems), Value::Scalar(s)) => {
            let target = s.as_ref();
            Value::Scalar(Scalar::Boolean(elems.iter().any(|v| v == target)))
        }
        (LhsArray::Scalar(elems), Value::Column(col)) => {
            if elems.len() == 0 || col.len() == 0 {
                return Value::Scalar(Scalar::Boolean(false));
            }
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
