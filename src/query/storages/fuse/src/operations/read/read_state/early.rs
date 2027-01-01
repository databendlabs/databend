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

use std::cmp::Reverse;

use databend_common_exception::ErrorCode;
use databend_common_expression::Scalar;
use databend_common_expression::types::number::F64;
use databend_common_sql::optimizer::ir::SelectivityEstimator;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use indexmap::IndexMap;

use super::*;

/// Furthest predicate boundary within half the projected compressed bytes.
/// Charge each column once and never cut across its last use.
fn io_position(
    spans: &IndexMap<usize, std::ops::Range<usize>>,
    sizes: &HashMap<usize, u64>,
) -> Option<usize> {
    let mut budget = sizes
        .values()
        .try_fold(0u64, |acc, &n| acc.checked_add(n))?
        / 2;
    let mut last_use = 0;
    let mut pos = None;
    for (&index, span) in spans {
        if span.start >= last_use && last_use > 0 {
            pos = Some(span.start);
        }
        let Some(left) = budget.checked_sub(*sizes.get(&index)?) else {
            return pos;
        };
        budget = left;
        last_use = last_use.max(span.end);
    }
    // All predicates fit. Only defer IO if there are actual output bytes left.
    if last_use > 0 && sizes.iter().any(|(i, &n)| n > 0 && !spans.contains_key(i)) {
        Some(last_use)
    } else {
        pos
    }
}

/// Move one internal decode boundary instead of adding a stage. On ties
/// move the later boundary, preserving the earlier filtering opportunity.
fn align_io_boundary(cuts: &mut [usize], pos: usize) -> Option<usize> {
    let index = (0..cuts.len())
        .rev()
        .min_by_key(|&i| cuts[i].abs_diff(pos))?;
    cuts[index] = pos;
    Some(index + 1)
}

/// Start with one predicate and double the target width (1, 2, 4, ...)
/// so later columns benefit from early filtering. Extend each cut through
/// the last use of each column to avoid decoding it twice.
///
/// For example, `[a > 1, b > 2, a < 5, c > 3]` initially cuts after `a > 1`.
/// Since `a` is used again, the first stage evaluates all three predicates
/// on `a` and `b`. The second evaluates `c > 3` on the surviving rows.
pub(super) fn split_stages(
    conjuncts: Vec<Expr<String>>,
    column_index: impl Fn(&String) -> Option<usize>,
    retain: impl Fn(usize) -> bool,
    valuable: impl Fn(&Expr<String>) -> bool,
    sizes: Option<&HashMap<usize, u64>>,
) -> Result<(Vec<EarlyStagePlan>, Option<usize>)> {
    // Insertion order is first-use order, so each column is consumed once.
    let mut spans = IndexMap::new();
    for (i, expr) in conjuncts.iter().enumerate() {
        for name in expr.column_refs().keys() {
            let index = column_index(name)
                .ok_or_else(|| ErrorCode::Internal(format!("Unknown early column {name}")))?;
            spans.entry(index).or_insert(i..i + 1).end = i + 1;
        }
    }
    let mut cuts = Vec::new();
    let mut uses = spans.values().peekable();
    let total = conjuncts.len();
    let mut width = 1;
    let mut end = 0;
    while end < total {
        let next = end;
        end = (end + width).min(total);
        width *= 2;
        while let Some(span) = uses.next_if(|span| span.start < end) {
            end = end.max(span.end);
        }
        // Skip weak cuts, not predicates. The final end is never movable.
        if end < total && (cuts.is_empty() || conjuncts[next..end].iter().any(&valuable)) {
            cuts.push(end);
        }
    }

    let first_stages = sizes
        .filter(|_| conjuncts.first().is_some_and(&valuable))
        .and_then(|sizes| io_position(&spans, sizes))
        .and_then(|pos| {
            if pos == total {
                // The remain reader already starts here; no decode cut needs to move.
                Some(cuts.len() + 1)
            } else {
                align_io_boundary(&mut cuts, pos)
            }
        });
    if total > 0 {
        cuts.push(total);
    }
    let mut stages = Vec::with_capacity(cuts.len());
    let mut spans = spans.into_iter().peekable();
    let mut exprs = conjuncts.into_iter();
    let mut start = 0;
    for end in cuts {
        let mut columns = Vec::new();
        while let Some((index, _)) = spans.next_if(|(_, span)| span.start < end) {
            columns.push(index);
        }
        columns.sort_unstable();
        let retained_indices = columns
            .iter()
            .enumerate()
            .filter_map(|(i, &index)| retain(index).then_some(i))
            .collect();
        stages.push(EarlyStagePlan {
            projection: Projection::Columns(columns),
            retained_indices,
            filter: conjunction(exprs.by_ref().take(end - start).collect())?,
            conjuncts: end - start,
        });
        start = end;
    }
    Ok((stages, first_stages))
}

/// Determinism alone does not make reordering safe (e.g. a guarded division).
/// Only move simple comparisons without casts or computed arguments.
fn can_reorder(expr: &Expr<String>) -> bool {
    let Expr::FunctionCall(call) = expr else {
        return false;
    };
    match call.function.signature.name.as_str() {
        "and" | "and_filters" | "is_true" | "not" => call.args.iter().all(can_reorder),
        "eq" | "noteq" | "lt" | "lte" | "gt" | "gte" | "like" => call
            .args
            .iter()
            .all(|arg| matches!(arg, Expr::ColumnRef(_) | Expr::Constant(_))),
        _ => false,
    }
}

// For adjacent integers, sum = min * non_null_rows + count(max).
// An approximate NDV of two alone cannot establish this property.
fn integer_frequency(stat: &ColumnStatistics, rows: u64, value: &Scalar) -> Option<f64> {
    let integer = |s: &Scalar| match s {
        Scalar::Number(n) => n.integer_to_i128(),
        _ => None,
    };
    let (min, max, value) = (integer(&stat.min)?, integer(&stat.max)?, integer(value)?);
    if min == max {
        return Some(if value == min { 1.0 } else { 0.0 });
    }
    if max - min != 1 || rows == 0 {
        return None;
    }
    let sum = integer(stat.sum.as_ref()?)?;
    let n = i128::from(rows);
    let high = sum.checked_sub(min.checked_mul(n)?)?;
    if !(0..=n).contains(&high) {
        return None;
    }
    let count = if value == max {
        high
    } else if value == min {
        n - high
    } else {
        0
    };
    Some(count as f64 / rows as f64)
}

// TODO: Support <, <=, >, >=, IN, NOT IN, AND, OR, IS NULL, IS NOT NULL.
// Apply NOT before accounting for nulls: neither LIKE nor NOT LIKE selects NULL.
fn match_rate(
    expr: &Expr<String>,
    stat: Option<&ColumnStatistics>,
    non_null_rows: u64,
) -> Option<f64> {
    let Expr::FunctionCall(call) = expr else {
        return None;
    };
    match (call.function.signature.name.as_str(), call.args.as_slice()) {
        ("not", [arg]) => Some(1.0 - match_rate(arg, stat, non_null_rows)?),
        ("like", [Expr::ColumnRef(_), Expr::Constant(pattern)]) => {
            let Scalar::String(pattern) = &pattern.scalar else {
                return None;
            };
            Some(SelectivityEstimator::like_selectivity(pattern))
        }
        (
            op @ ("eq" | "noteq"),
            [Expr::ColumnRef(_), Expr::Constant(c)] | [Expr::Constant(c), Expr::ColumnRef(_)],
        ) => {
            let stat = stat?;
            let frequency = integer_frequency(stat, non_null_rows, &c.scalar).or_else(|| {
                stat.distinct_of_values
                    .filter(|&n| n > 1)
                    .map(|n| 1.0 / n as f64)
            })?;
            Some(if op == "eq" {
                frequency
            } else {
                1.0 - frequency
            })
        }
        _ => None,
    }
}

fn rejection(expr: &Expr<String>, stat: Option<&ColumnStatistics>, rows: u64) -> Option<f64> {
    let predicate = match expr {
        Expr::FunctionCall(call) if call.function.signature.name == "is_true" => &call.args[0],
        _ => expr,
    };
    let non_null = rows.saturating_sub(stat.map_or(0, |s| s.null_count));
    let rate = match_rate(predicate, stat, non_null)?;
    Some(1.0 - non_null as f64 / rows.max(1) as f64 * rate)
}

pub(super) fn halves_input<'a>(
    expr: &Expr<String>,
    rows: u64,
    stats: &impl Fn(&String) -> Option<&'a ColumnStatistics>,
) -> bool {
    expr.column_refs()
        .keys()
        .any(|name| rejection(expr, stats(name), rows).is_some_and(|rate| rate >= 0.5))
}

/// Rank selective predicates by rejection per byte, then weak or unknown ones by size.
pub(super) fn sort_predicates<'a>(
    predicates: &mut [Expr<String>],
    rows: u64,
    stats: impl Fn(&String) -> Option<(u64, Option<&'a ColumnStatistics>)>,
) {
    for group in predicates.split_mut(|expr| !can_reorder(expr)) {
        group.sort_by_cached_key(|expr| {
            let mut bytes = 0u64;
            let mut rejected = None;
            for name in expr.column_refs().keys() {
                let Some((size, stat)) = stats(name) else {
                    return (true, Reverse(F64::from(0.0)));
                };
                bytes = bytes.saturating_add(size);
                if let Some(rate) = rejection(expr, stat, rows) {
                    rejected = Some(rate);
                }
            }
            let strong = rejected.filter(|&rate| rate >= 0.5);
            let score = strong.unwrap_or(1.0) / bytes.max(1) as f64;
            (strong.is_none(), Reverse(F64::from(score)))
        });
    }
}

#[allow(clippy::too_many_arguments)]
pub(in crate::operations::read) fn filter_early_stages(
    stages: &mut [EarlyStage],
    part: &FuseBlockPartInfo,
    chunks: &mut HashMap<ColumnId, DataItem>,
    shared: &HashSet<ColumnId>,
    mut output: EarlyBatchesOutput,
    exact: bool,
    threshold: u64,
    batch_rows: Option<usize>,
) -> Result<EarlyBatchesOutput> {
    for (i, stage) in stages.iter_mut().enumerate().skip(output.completed) {
        let data = take_chunks(chunks, stage.read_ids(), shared);
        if output
            .selection
            .as_ref()
            .is_some_and(|b| b.null_count() == b.len())
        {
            output.bytes += ChunkBytes::of_chunks(part, &data).undecoded();
            continue;
        }
        let pruned = if i == 0 { selected_rows(part) } else { None };
        filter_early_stage(
            stage,
            part,
            data,
            &mut output,
            exact,
            threshold,
            batch_rows,
            pruned,
        )?;
    }
    output.completed = stages.len();
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_align_io_boundary() {
        for (pos, first, expected) in [
            (3, 2, [1, 3, 7]),
            (4, 2, [1, 4, 7]),
            (5, 3, [1, 3, 5]),
            (6, 3, [1, 3, 6]),
            (9, 3, [1, 3, 9]),
        ] {
            let mut cuts = [1, 3, 7];
            assert_eq!(align_io_boundary(&mut cuts, pos), Some(first));
            assert_eq!(cuts, expected);
        }
        assert_eq!(align_io_boundary(&mut [], 1), None);
    }

    #[test]
    fn test_io_position() {
        let single = IndexMap::from([(0, 0..1)]);
        let sizes = HashMap::from([(0, 10), (1, 10)]);
        assert_eq!(io_position(&single, &sizes), Some(1));
        assert_eq!(io_position(&single, &HashMap::from([(0, 10)])), None);
        assert_eq!(
            io_position(&single, &HashMap::from([(0, 11), (1, 9)])),
            None
        );
        assert_eq!(io_position(&IndexMap::from([(0, 0..3)]), &sizes), Some(3));

        let sizes = HashMap::from([(0, 10), (1, 20), (2, 30)]);
        let spans = IndexMap::from([(0, 0..1), (1, 1..2), (2, 2..3)]);
        assert_eq!(io_position(&spans, &sizes), Some(2));
        let shared = IndexMap::from([(0, 0..3), (1, 1..2), (2, 2..3)]);
        assert_eq!(io_position(&shared, &sizes), None);
        let wide = HashMap::from([(0, 60), (1, 20), (2, 30)]);
        assert_eq!(io_position(&spans, &wide), None);
        let repeated = IndexMap::from([(0, 0..2), (1, 2..3), (2, 3..4)]);
        assert_eq!(io_position(&repeated, &sizes), Some(3));
    }

    #[test]
    fn test_integer_frequency() {
        let num = |v: i64| Scalar::Number(v.into());
        let mut stat = ColumnStatistics::new(num(-2), num(-1), 2, 0, Some(2));
        assert_eq!(integer_frequency(&stat, 4, &num(-1)), None);
        stat.sum = Some(num(-7));
        assert_eq!(integer_frequency(&stat, 4, &num(-1)), Some(0.25));
        assert_eq!(integer_frequency(&stat, 4, &num(-2)), Some(0.75));
        assert_eq!(integer_frequency(&stat, 4, &num(0)), Some(0.0));
        assert_eq!(integer_frequency(&stat, 0, &num(-1)), None);
        stat.sum = Some(num(-9));
        assert_eq!(integer_frequency(&stat, 4, &num(-1)), None);
        stat.min = num(-3);
        assert_eq!(integer_frequency(&stat, 4, &num(-1)), None);
        stat.min = num(-1);
        stat.sum = None;
        assert_eq!(integer_frequency(&stat, 4, &num(-1)), Some(1.0));
    }
}
