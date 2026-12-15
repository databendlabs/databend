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

use databend_common_expression::ScalarRef;
use databend_storages_common_table_meta::meta::ColumnStatistics;

/// Whether the rows that `stats` cover may hold an ON CONFLICT key of one
/// column, given the least and the greatest of the keys looked for.
///
/// `row_count` is the number of rows `stats` cover, when known, and only for
/// a column whose statistics count rows.
///
/// - A NULL key conflicts with nothing: a row with one is not a deletion
///   candidate.
/// - Rows that are all NULL hold no key. Null bounds alone do not show that:
///   the statistics may not cover every row, so it takes a known `row_count`,
///   see [`ColumnStatistics::is_all_null`].
/// - A null bound is an unknown bound and excludes nothing on its side.
/// - Bounds that cannot be ordered against the keys exclude nothing.
pub(super) fn may_hold_keys(
    stats: &ColumnStatistics,
    row_count: Option<u64>,
    key_min: &ScalarRef,
    key_max: &ScalarRef,
) -> bool {
    if key_min.is_null() || key_max.is_null() {
        return false;
    }
    if row_count.is_some_and(|row_count| stats.is_all_null(row_count)) {
        return false;
    }
    let (min, max) = (stats.min().as_ref(), stats.max().as_ref());
    let below = !min.is_null() && key_max.partial_cmp(&min) == Some(Ordering::Less);
    let above = !max.is_null() && key_min.partial_cmp(&max) == Some(Ordering::Greater);
    !(below || above)
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Scalar;
    use databend_common_expression::types::NumberScalar;

    use super::*;

    fn int(value: i32) -> Scalar {
        Scalar::Number(NumberScalar::Int32(value))
    }

    fn string(value: &str) -> Scalar {
        Scalar::String(value.to_string())
    }

    fn holds(stats: &ColumnStatistics, row_count: Option<u64>, min: &Scalar, max: &Scalar) -> bool {
        may_hold_keys(stats, row_count, &min.as_ref(), &max.as_ref())
    }

    #[test]
    fn test_known_bounds() {
        let stats = ColumnStatistics::new(int(10), int(20), 0, 0, None);
        assert!(holds(&stats, Some(5), &int(20), &int(30)));
        assert!(holds(&stats, Some(5), &int(0), &int(10)));
        assert!(holds(&stats, Some(5), &int(0), &int(30)));
        assert!(!holds(&stats, Some(5), &int(21), &int(30)));
        assert!(!holds(&stats, Some(5), &int(0), &int(9)));
        // Keys of another type cannot be ordered against the bounds.
        assert!(holds(&stats, Some(5), &string("a"), &string("b")));
    }

    #[test]
    fn test_null_keys_conflict_with_nothing() {
        let stats = ColumnStatistics::new(int(10), int(20), 1, 0, None);
        assert!(!holds(&stats, Some(5), &Scalar::Null, &Scalar::Null));
        let nulls = ColumnStatistics::new(Scalar::Null, Scalar::Null, 5, 0, None);
        assert!(!holds(&nulls, None, &Scalar::Null, &Scalar::Null));
    }

    #[test]
    fn test_null_bounds_exclude_only_rows_that_are_all_null() {
        let nulls = ColumnStatistics::new(Scalar::Null, Scalar::Null, 1, 0, None);
        // Every row is NULL.
        assert!(!holds(&nulls, Some(1), &int(7), &int(7)));
        // The statistics do not cover one of the two rows, as those of a
        // segment with a block written before the column was added: the row
        // reads as the default, which may be the key.
        assert!(holds(&nulls, Some(2), &int(7), &int(7)));
        // Nor do null bounds show it without a row count.
        assert!(holds(&nulls, None, &int(7), &int(7)));
    }

    #[test]
    fn test_one_null_bound_is_unknown() {
        // The upper bound of a string that has no truncated upper bound.
        let open = ColumnStatistics::new(string("b"), Scalar::Null, 0, 0, None);
        assert!(holds(&open, Some(3), &string("z"), &string("z")));
        assert!(holds(&open, Some(3), &string("b"), &string("b")));
        assert!(!holds(&open, Some(3), &string("a"), &string("a")));

        let open = ColumnStatistics::new(Scalar::Null, string("y"), 0, 0, None);
        assert!(holds(&open, Some(3), &string("a"), &string("a")));
        assert!(!holds(&open, Some(3), &string("z"), &string("z")));
    }
}
