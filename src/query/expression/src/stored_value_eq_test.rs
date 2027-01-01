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

use databend_common_column::types::months_days_micros;
use databend_common_column::types::timestamp_tz;

use crate::Column;
use crate::Domain;
use crate::FromData;
use crate::Scalar;
use crate::ScalarRef;
use crate::types::Float32Type;
use crate::types::Float64Type;
use crate::types::IntervalType;
use crate::types::NumberDomain;
use crate::types::NumberScalar;
use crate::types::SimpleDomain;
use crate::types::TimestampTzType;
use crate::types::VariantType;
use crate::types::decimal::DecimalColumn;
use crate::types::decimal::DecimalScalar;
use crate::types::decimal::DecimalSize;
use crate::types::number::F32;
use crate::types::number::F64;

#[test]
fn test_scalar_and_column_same_stored_value() {
    let f32_val = |v: f32| Scalar::Number(NumberScalar::Float32(v.into()));
    let f64_val = |v: f64| Scalar::Number(NumberScalar::Float64(v.into()));
    let same = |l: &Scalar, r: &Scalar| l.as_ref().same_stored_value(&r.as_ref());

    // Float signed zeros and NaN payloads.
    assert!(same(&f32_val(1.5), &f32_val(1.5)));
    assert!(!same(&f32_val(0.0), &f32_val(-0.0)));
    assert!(!same(&f64_val(-0.0), &f64_val(0.0)));
    assert!(same(&f64_val(f64::NAN), &f64_val(f64::NAN)));
    let other_nan = f64::from_bits(f64::NAN.to_bits() | 1);
    assert!(!same(&f64_val(f64::NAN), &f64_val(other_nan)));

    // Interval: `1 month` == `30 days` and `1 day` == `24 hours` under `==`, but differ in storage.
    let one_month = months_days_micros::new(1, 0, 0);
    let thirty_days = months_days_micros::new(0, 30, 0);
    let one_day = months_days_micros::new(0, 1, 0);
    let twenty_four_hours = months_days_micros::new(0, 0, 24 * 3600 * 1_000_000);
    assert_eq!(one_month, thirty_days);
    assert_eq!(one_day, twenty_four_hours);
    assert!(!ScalarRef::Interval(one_month).same_stored_value(&ScalarRef::Interval(thirty_days)));
    assert!(
        !ScalarRef::Interval(one_day).same_stored_value(&ScalarRef::Interval(twenty_four_hours))
    );
    assert!(ScalarRef::Interval(one_month).same_stored_value(&ScalarRef::Interval(one_month)));

    // TimestampTz: same UTC instant at different timezone offsets.
    let utc = timestamp_tz::new(1_000_000, 0);
    let east8 = timestamp_tz::new(1_000_000, 8 * 3600);
    assert_eq!(utc, east8);
    assert!(!ScalarRef::TimestampTz(utc).same_stored_value(&ScalarRef::TimestampTz(east8)));
    assert!(ScalarRef::TimestampTz(east8).same_stored_value(&ScalarRef::TimestampTz(east8)));

    // Variant: JSONB `25` vs `25.00` and `[3]` vs `[3.0]`.
    let v_int = jsonb::parse_value(b"25").unwrap().to_vec().unwrap();
    let v_dec = jsonb::parse_value(b"25.00").unwrap().to_vec().unwrap();
    assert_eq!(
        Scalar::Variant(v_int.clone()),
        Scalar::Variant(v_dec.clone())
    );
    assert!(!same(
        &Scalar::Variant(v_int.clone()),
        &Scalar::Variant(v_dec.clone())
    ));
    assert!(same(
        &Scalar::Variant(v_dec.clone()),
        &Scalar::Variant(v_dec.clone())
    ));

    // Nested containers (`Tuple` and `Array`).
    assert!(!same(
        &Scalar::Tuple(vec![Scalar::Interval(one_month), f64_val(1.0)]),
        &Scalar::Tuple(vec![Scalar::Interval(thirty_days), f64_val(1.0)]),
    ));
    let arr_pos = Scalar::Array(Float32Type::from_data(vec![F32::from(0.0)]));
    let arr_neg = Scalar::Array(Float32Type::from_data(vec![F32::from(-0.0)]));
    assert!(!same(&arr_pos, &arr_neg));

    // Vectorized column comparisons (including Nullable).
    let col_iv_l =
        IntervalType::from_opt_data(vec![Some(one_month), Some(one_month), None, Some(one_day)]);
    let col_iv_r =
        IntervalType::from_opt_data(vec![Some(one_month), Some(thirty_days), None, None]);
    let iv_mask: Vec<bool> = col_iv_l.same_stored_values(&col_iv_r).iter().collect();
    assert_eq!(iv_mask, vec![true, false, true, false]);

    let col_tz_l = TimestampTzType::from_data(vec![utc, utc]);
    let col_tz_r = TimestampTzType::from_data(vec![utc, east8]);
    let tz_mask: Vec<bool> = col_tz_l.same_stored_values(&col_tz_r).iter().collect();
    assert_eq!(tz_mask, vec![true, false]);

    let col_var_l = VariantType::from_data(vec![v_int.clone(), v_dec.clone()]);
    let col_var_r = VariantType::from_data(vec![v_dec.clone(), v_dec.clone()]);
    let var_mask: Vec<bool> = col_var_l.same_stored_values(&col_var_r).iter().collect();
    assert_eq!(var_mask, vec![false, true]);

    let col_f64 =
        Float64Type::from_opt_data(vec![Some(F64::from(0.0)), Some(F64::from(-0.0)), None]);
    let scalar_mask: Vec<bool> = col_f64
        .same_stored_values_with_scalar(&f64_val(0.0).as_ref())
        .iter()
        .collect();
    assert_eq!(scalar_mask, vec![true, false, false]);
    let null_mask: Vec<bool> = col_f64
        .same_stored_values_with_scalar(&ScalarRef::Null)
        .iter()
        .collect();
    assert_eq!(null_mask, vec![false, false, true]);

    // Non-strict in-memory decimals with identical `(precision, scale)` compare equal across
    // backing integer widths (`Decimal64` vs `Decimal128`), while distinct scales stay distinct.
    let sz_10_2 = DecimalSize::new_unchecked(10, 2);
    let sz_10_3 = DecimalSize::new_unchecked(10, 3);
    assert!(
        ScalarRef::Decimal(DecimalScalar::Decimal64(100, sz_10_2))
            .same_stored_value(&ScalarRef::Decimal(DecimalScalar::Decimal128(100, sz_10_2)))
    );
    assert!(
        !ScalarRef::Decimal(DecimalScalar::Decimal64(100, sz_10_2))
            .same_stored_value(&ScalarRef::Decimal(DecimalScalar::Decimal64(100, sz_10_3)))
    );
    let dec64_col = Column::Decimal(DecimalColumn::Decimal64(vec![100, 200].into(), sz_10_2));
    let dec128_col = Column::Decimal(DecimalColumn::Decimal128(vec![100, 205].into(), sz_10_2));
    let dec_mask: Vec<bool> = dec64_col.same_stored_values(&dec128_col).iter().collect();
    assert_eq!(dec_mask, vec![true, false]);
}

#[test]
fn test_timestamp_tz_and_interval_domain_merge_and_non_singleton() {
    let utc = timestamp_tz::new(1_000_000, 0);
    let east8 = timestamp_tz::new(1_000_000, 8 * 3600);
    let later = timestamp_tz::new(5_000_000, 0);

    let d_utc = Domain::TimestampTz(SimpleDomain { min: utc, max: utc });
    let d_east8 = Domain::TimestampTz(SimpleDomain {
        min: east8,
        max: later,
    });
    let merged = d_utc.merge(&d_east8);
    assert_eq!(
        merged,
        Domain::TimestampTz(SimpleDomain {
            min: utc,
            max: later,
        })
    );

    // `SimpleDomain` bounds only `Ord` (UTC instant / `total_micros()`), so equal bounds must NOT
    // report a singleton scalar that could overwrite distinct offsets or `(months, days, micros)`.
    let same_instant_merged = d_utc.merge(&Domain::TimestampTz(SimpleDomain {
        min: east8,
        max: east8,
    }));
    assert_eq!(same_instant_merged.as_singleton(), None);
    assert_eq!(d_utc.as_singleton(), None);

    let d_month = Domain::Interval(SimpleDomain {
        min: months_days_micros::new(1, 0, 0),
        max: months_days_micros::new(1, 0, 0),
    });
    let d_days = Domain::Interval(SimpleDomain {
        min: months_days_micros::new(0, 30, 0),
        max: months_days_micros::new(0, 30, 0),
    });
    assert_eq!(d_month.merge(&d_days).as_singleton(), None);
    assert_eq!(d_month.as_singleton(), None);

    // Mixed `[-0.0, +0.0]` float domains (whether from `Domain::merge` or mixed columns) must NOT
    // fold to a singleton sign bit, whereas pure `[-0.0]` or `[+0.0]` singletons still fold cleanly.
    let d_neg_zero = Domain::Number(NumberDomain::Float64(SimpleDomain {
        min: F64::from(-0.0),
        max: F64::from(-0.0),
    }));
    let d_pos_zero = Domain::Number(NumberDomain::Float64(SimpleDomain {
        min: F64::from(0.0),
        max: F64::from(0.0),
    }));
    let d_nonzero = Domain::Number(NumberDomain::Float64(SimpleDomain {
        min: F64::from(1.5),
        max: F64::from(1.5),
    }));
    assert_eq!(d_neg_zero.merge(&d_pos_zero).as_singleton(), None);
    assert_eq!(d_pos_zero.merge(&d_neg_zero).as_singleton(), None);
    let col_mixed_zeros = Float64Type::from_data(vec![0.0_f64, -0.0_f64, 0.0_f64]);
    assert_eq!(col_mixed_zeros.domain().as_singleton(), None);
    assert!(
        d_neg_zero
            .as_singleton()
            .unwrap()
            .as_ref()
            .same_stored_value(&ScalarRef::Number(NumberScalar::Float64(F64::from(-0.0))))
    );
    assert!(
        d_pos_zero
            .as_singleton()
            .unwrap()
            .as_ref()
            .same_stored_value(&ScalarRef::Number(NumberScalar::Float64(F64::from(0.0))))
    );
    assert_eq!(
        d_nonzero.as_singleton(),
        Some(Scalar::Number(NumberScalar::Float64(F64::from(1.5))))
    );
}

#[test]
fn test_hash_stored_value_and_expr_constant_equality() {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::Hash;
    use std::hash::Hasher;

    use crate::Expr;
    use crate::types::DataType;
    use crate::types::NumberDataType;

    fn hash_of<T: Hash>(value: &T) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    fn stored_hash(scalar: &Scalar) -> u64 {
        let mut hasher = DefaultHasher::new();
        scalar.as_ref().hash_stored_value(&mut hasher);
        hasher.finish()
    }

    // Distinct stored representations that compare equal under logical SQL `=` must NOT collide
    // as `Expr::Constant` / `RemoteExpr::Constant` keys (used by `ConditionCache` and `apply_cse`).
    let distinct_pairs = [
        (
            Scalar::Number(NumberScalar::Float64((-0.0_f64).into())),
            Scalar::Number(NumberScalar::Float64(0.0_f64.into())),
            DataType::Number(NumberDataType::Float64),
        ),
        (
            Scalar::Number(NumberScalar::Float64(
                f64::from_bits(0x7ff8_0000_0000_0001).into(),
            )),
            Scalar::Number(NumberScalar::Float64(
                f64::from_bits(0x7ff8_0000_0000_0002).into(),
            )),
            DataType::Number(NumberDataType::Float64),
        ),
        (
            Scalar::Interval(months_days_micros::new(1, 0, 0)),
            Scalar::Interval(months_days_micros::new(0, 30, 0)),
            DataType::Interval,
        ),
        (
            Scalar::TimestampTz(timestamp_tz::new(1_706_659_200_000_000, 0)),
            Scalar::TimestampTz(timestamp_tz::new(1_706_659_200_000_000, 8 * 3600)),
            DataType::TimestampTz,
        ),
        (
            Scalar::Variant(jsonb::parse_value(b"25").unwrap().to_vec().unwrap()),
            Scalar::Variant(jsonb::parse_value(b"25.00").unwrap().to_vec().unwrap()),
            DataType::Variant,
        ),
    ];

    for (left, right, ty) in distinct_pairs {
        assert!(!left.as_ref().same_stored_value(&right.as_ref()));
        assert_ne!(stored_hash(&left), stored_hash(&right));

        let left_expr: Expr = Expr::constant(left.clone(), Some(ty.clone()));
        let right_expr: Expr = Expr::constant(right.clone(), Some(ty.clone()));
        assert_ne!(left_expr, right_expr);
        assert_ne!(hash_of(&left_expr), hash_of(&right_expr));

        let left_remote = left_expr.as_remote_expr();
        let right_remote = right_expr.as_remote_expr();
        assert_ne!(left_remote, right_remote);
        assert_ne!(hash_of(&left_remote), hash_of(&right_remote));
    }

    // Equal stored values (including cross-width in-memory Decimals with matching DecimalSize)
    // must produce identical hashes.
    let size = DecimalSize::new_unchecked(10, 2);
    let dec64 = Scalar::Decimal(DecimalScalar::Decimal64(1234, size));
    let dec128 = Scalar::Decimal(DecimalScalar::Decimal128(1234, size));
    assert!(dec64.as_ref().same_stored_value(&dec128.as_ref()));
    assert_eq!(stored_hash(&dec64), stored_hash(&dec128));

    let dec_ty = DataType::Decimal(size);
    let e64: Expr = Expr::constant(dec64, Some(dec_ty.clone()));
    let e128: Expr = Expr::constant(dec128, Some(dec_ty));
    assert_eq!(e64, e128);
    assert_eq!(hash_of(&e64), hash_of(&e128));
}

#[test]
fn test_datablock_const_kernels_preserve_stored_values() {
    use crate::BlockEntry;
    use crate::DataBlock;
    use crate::types::DataType;
    use crate::types::NumberDataType;

    let east8 = Scalar::TimestampTz(timestamp_tz::new(1_706_659_200_000_000, 8 * 3600));
    let utc = Scalar::TimestampTz(timestamp_tz::new(1_706_659_200_000_000, 0));
    let one_month = Scalar::Interval(months_days_micros::new(1, 0, 0));
    let thirty_days = Scalar::Interval(months_days_micros::new(0, 30, 0));
    let v_int = Scalar::Variant(jsonb::parse_value(b"25").unwrap().to_vec().unwrap());
    let v_dec = Scalar::Variant(jsonb::parse_value(b"25.00").unwrap().to_vec().unwrap());
    let neg_zero = Scalar::Number(NumberScalar::Float64((-0.0_f64).into()));
    let pos_zero = Scalar::Number(NumberScalar::Float64(0.0_f64.into()));

    let b0 = DataBlock::new(
        vec![
            BlockEntry::new_const_column(DataType::TimestampTz, east8.clone(), 1),
            BlockEntry::new_const_column(DataType::Interval, one_month.clone(), 1),
            BlockEntry::new_const_column(DataType::Variant, v_int.clone(), 1),
            BlockEntry::new_const_column(
                DataType::Number(NumberDataType::Float64),
                neg_zero.clone(),
                1,
            ),
        ],
        1,
    );
    let b1 = DataBlock::new(
        vec![
            BlockEntry::new_const_column(DataType::TimestampTz, utc.clone(), 1),
            BlockEntry::new_const_column(DataType::Interval, thirty_days.clone(), 1),
            BlockEntry::new_const_column(DataType::Variant, v_dec.clone(), 1),
            BlockEntry::new_const_column(
                DataType::Number(NumberDataType::Float64),
                pos_zero.clone(),
                1,
            ),
        ],
        1,
    );

    for merged in [
        DataBlock::concat(&[b0.clone(), b1.clone()]).unwrap(),
        DataBlock::take_blocks(&[b0, b1], &[(0, 0), (1, 0)]),
    ] {
        let expected_row0 = [&east8, &one_month, &v_int, &neg_zero];
        let expected_row1 = [&utc, &thirty_days, &v_dec, &pos_zero];
        for (col_idx, (exp0, exp1)) in expected_row0.into_iter().zip(expected_row1).enumerate() {
            let entry = merged.get_by_offset(col_idx);
            let actual0 = unsafe { entry.index_unchecked(0) };
            let actual1 = unsafe { entry.index_unchecked(1) };
            assert!(actual0.same_stored_value(&exp0.as_ref()), "col {col_idx}");
            assert!(actual1.same_stored_value(&exp1.as_ref()), "col {col_idx}");
        }
    }
}
