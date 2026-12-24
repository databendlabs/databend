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

//! Pure `ColumnStatistics`-based zero-decode prechecks for in-place block patching.

use std::collections::BTreeMap;

use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataType;
use databend_common_expression::types::DecimalScalar;
use databend_storages_common_table_meta::meta::ColumnStatistics;

use crate::statistics::STATS_STRING_PREFIX_LEN;

/// Whether `scalar` has the exact non-float ordered representation of `inner_dt` (so `Ord`
/// comparisons and `min == max` equality match stored `same_stored_value` semantics bit-for-bit).
fn scalar_matches_exact_ordered_type(scalar: &Scalar, inner_dt: &DataType) -> bool {
    match (scalar, inner_dt) {
        (Scalar::Boolean(_), DataType::Boolean)
        | (Scalar::Date(_), DataType::Date)
        | (Scalar::Timestamp(_), DataType::Timestamp)
        | (Scalar::TimestampNtz(_), DataType::TimestampNtz)
        | (Scalar::String(_), DataType::String) => true,
        (Scalar::Number(ns), DataType::Number(nt)) if nt.is_integer() => ns.data_type() == *nt,
        (Scalar::Decimal(ds), DataType::Decimal(s2)) => matches!(
            (ds, DecimalDataType::from(*s2)),
            (
                DecimalScalar::Decimal64(_, s1),
                DecimalDataType::Decimal64(sz)
            ) | (
                DecimalScalar::Decimal128(_, s1),
                DecimalDataType::Decimal128(sz)
            ) | (
                DecimalScalar::Decimal256(_, s1),
                DecimalDataType::Decimal256(sz)
            ) if *s1 == sz
        ),
        _ => false,
    }
}

/// Whether `dt` is a top-level non-nested nullable column whose leaf `ColumnStatistics.null_count`
/// counts nulls of the column itself (excluding `Tuple` / `Array` / `Map` / `Vector`, where a
/// single leaf's `null_count` counts inner field/element nulls such as `tuple(NULL)`).
pub(super) fn is_top_level_nullable_scalar(dt: &DataType) -> bool {
    dt.is_nullable()
        && !matches!(
            dt.remove_nullable(),
            DataType::Tuple(_) | DataType::Array(_) | DataType::Map(_) | DataType::Vector(_)
        )
}

/// Whether `old_st` proves every row in the block holds the exact non-null value `old_st.min`.
pub(super) fn is_exact_const_stat(
    dt: &DataType,
    col_id: ColumnId,
    old_st: &ColumnStatistics,
    truncate_lens: &BTreeMap<ColumnId, usize>,
) -> bool {
    if old_st.null_count != 0 || old_st.min == Scalar::Null || old_st.min != old_st.max {
        return false;
    }
    let inner_dt = dt.remove_nullable();
    if !scalar_matches_exact_ordered_type(&old_st.min, &inner_dt) {
        return false;
    }
    if let Scalar::String(s) = &old_st.min {
        return !truncate_lens.contains_key(&col_id) && s.len() < STATS_STRING_PREFIX_LEN;
    }
    true
}

/// Whether `new_col` writes at least one non-null value strictly outside `[old_st.min, old_st.max]`,
/// proving the column changed without decoding the stored column first.
pub(super) fn is_definitely_out_of_range(
    dt: &DataType,
    old_st: &ColumnStatistics,
    new_col: &Column,
) -> bool {
    let inner_dt = dt.remove_nullable();
    let min_bound =
        scalar_matches_exact_ordered_type(&old_st.min, &inner_dt).then(|| old_st.min.as_ref());
    let max_bound =
        scalar_matches_exact_ordered_type(&old_st.max, &inner_dt).then(|| old_st.max.as_ref());
    if min_bound.is_none() && max_bound.is_none() {
        return false;
    }
    for i in 0..new_col.len() {
        let Some(v) = new_col.index(i) else {
            continue;
        };
        if matches!(v, ScalarRef::Null) {
            continue;
        }
        if min_bound.as_ref().is_some_and(|lo| &v < lo)
            || max_bound.as_ref().is_some_and(|hi| &v > hi)
        {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::StringType;

    use super::*;

    #[test]
    fn test_col_stats_const_and_range_prechecks() {
        let empty_trunc = BTreeMap::new();

        // 1. Float64 0.0 must NEVER be treated as exact constant because stored block could hold -0.0.
        let float_dt = DataType::Number(NumberDataType::Float64);
        let float_zero_st = ColumnStatistics::new(
            Scalar::Number(NumberScalar::Float64(0.0.into())),
            Scalar::Number(NumberScalar::Float64(0.0.into())),
            0,
            64,
            Some(1),
        );
        assert!(!is_exact_const_stat(
            &float_dt,
            1,
            &float_zero_st,
            &empty_trunc
        ));
        let neg_zero_col = Float64Type::from_data(vec![-0.0]);
        assert!(!is_definitely_out_of_range(
            &float_dt,
            &float_zero_st,
            &neg_zero_col
        ));

        // 2. Integer exact const & out-of-range check, plus schema-evolved width mismatch safety.
        let i64_dt = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int64)));
        let i64_const_st = ColumnStatistics::new(
            Scalar::Number(NumberScalar::Int64(42)),
            Scalar::Number(NumberScalar::Int64(42)),
            0,
            64,
            Some(1),
        );
        assert!(is_exact_const_stat(&i64_dt, 2, &i64_const_st, &empty_trunc));
        assert!(!is_definitely_out_of_range(
            &i64_dt,
            &i64_const_st,
            &Int64Type::from_opt_data(vec![Some(42), None]),
        ));
        assert!(is_definitely_out_of_range(
            &i64_dt,
            &i64_const_st,
            &Int64Type::from_opt_data(vec![Some(42), Some(43)]),
        ));

        // Legacy Int32 stats on widened Int64 column must NOT match.
        let i32_legacy_st = ColumnStatistics::new(
            Scalar::Number(NumberScalar::Int32(42)),
            Scalar::Number(NumberScalar::Int32(42)),
            0,
            32,
            Some(1),
        );
        assert!(!is_exact_const_stat(
            &i64_dt,
            2,
            &i32_legacy_st,
            &empty_trunc
        ));
        assert!(!is_definitely_out_of_range(
            &i64_dt,
            &i32_legacy_st,
            &Int64Type::from_data(vec![100]),
        ));

        // 3. String exact const requires len < STATS_STRING_PREFIX_LEN (16) and no custom truncate len.
        let str_dt = DataType::String;
        let short_st = ColumnStatistics::new(
            Scalar::String("active".to_string()),
            Scalar::String("active".to_string()),
            0,
            64,
            Some(1),
        );
        assert!(is_exact_const_stat(&str_dt, 3, &short_st, &empty_trunc));
        assert!(!is_exact_const_stat(
            &str_dt,
            3,
            &short_st,
            &BTreeMap::from([(3, 4usize)]),
        ));
        let len16 = "a".repeat(STATS_STRING_PREFIX_LEN);
        let len16_st = ColumnStatistics::new(
            Scalar::String(len16.clone()),
            Scalar::String(len16),
            0,
            64,
            Some(1),
        );
        assert!(!is_exact_const_stat(&str_dt, 3, &len16_st, &empty_trunc));
        assert!(is_definitely_out_of_range(
            &str_dt,
            &short_st,
            &StringType::from_data(vec!["zebra"]),
        ));

        // 4. Decimal precision/scale and width check.
        let sz24_2 = DecimalSize::new(24, 2).unwrap();
        let dec_dt = DataType::Decimal(sz24_2);
        let dec_st = ColumnStatistics::new(
            Scalar::Decimal(DecimalScalar::Decimal128(1000, sz24_2)),
            Scalar::Decimal(DecimalScalar::Decimal128(1000, sz24_2)),
            0,
            64,
            Some(1),
        );
        assert!(is_exact_const_stat(&dec_dt, 4, &dec_st, &empty_trunc));
        let mismatched_scale_dt = DataType::Decimal(DecimalSize::new(24, 4).unwrap());
        assert!(!is_exact_const_stat(
            &mismatched_scale_dt,
            4,
            &dec_st,
            &empty_trunc
        ));
        let mismatched_width_dt = DataType::Decimal(DecimalSize::new(12, 2).unwrap());
        assert!(!is_exact_const_stat(
            &mismatched_width_dt,
            4,
            &dec_st,
            &empty_trunc
        ));

        // 5. Nullable 1-field Tuple must NOT be treated as top-level all-NULL from leaf stats.
        let nullable_tup1 =
            DataType::Nullable(Box::new(DataType::Tuple(vec![DataType::Nullable(
                Box::new(DataType::Number(NumberDataType::Int32)),
            )])));
        assert!(!is_top_level_nullable_scalar(&nullable_tup1));
        assert!(is_top_level_nullable_scalar(&i64_dt));
    }
}
