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

/// Start with one predicate and double the target width (1, 2, 4, ...)
/// so later columns benefit from early filtering. Extend each cut through
/// the last use of each column to avoid decoding it twice.
///
/// For example, `[a > 1, b > 2, a < 5, c > 3]` initially cuts after `a > 1`.
/// Since `a` is used again, the first stage evaluates all three predicates
/// on `a` and `b`. The second evaluates `c > 3` on the surviving rows.
pub(super) fn split_early(
    conjuncts: Vec<Expr<String>>,
    column_index: impl Fn(&String) -> Option<usize>,
    retain: impl Fn(usize) -> bool,
    valuable: impl Fn(&Expr<String>) -> bool,
    late: &mut Vec<Expr<String>>,
) -> Result<Vec<EarlyStagePlan>> {
    // Insertion order is first-use order, so each column is consumed once.
    let mut spans = IndexMap::new();
    for (i, expr) in conjuncts.iter().enumerate() {
        for name in expr.column_refs().keys() {
            let index = column_index(name)
                .ok_or_else(|| ErrorCode::Internal(format!("Unknown early column {name}")))?;
            spans.entry(index).or_insert(i..i + 1).end = i + 1;
        }
    }
    let mut spans = spans.into_iter().peekable();
    let mut stages = Vec::new();
    let total = conjuncts.len();
    let mut exprs = conjuncts.into_iter();
    let mut start = 0;
    let mut width = 1;
    let mut end = 0;
    let mut indices = Vec::new();
    while end < total {
        let next = end;
        end = (end + width).min(total);
        width *= 2;
        while let Some((index, span)) = spans.next_if(|(_, span)| span.start < end) {
            end = end.max(span.end);
            indices.push(index);
        }
        // Skip weak cuts, not predicates: carry their columns into the next group.
        let group = &exprs.as_slice()[next - start..end - start];
        if !stages.is_empty() && !group.iter().any(&valuable) {
            if end < total {
                continue;
            }
            if !late.is_empty() {
                late.splice(..0, exprs);
                break;
            }
        }
        indices.sort_unstable();
        let retained_indices = indices
            .iter()
            .enumerate()
            .filter_map(|(i, &index)| retain(index).then_some(i))
            .collect();
        stages.push(EarlyStagePlan {
            projection: Projection::Columns(std::mem::take(&mut indices)),
            retained_indices,
            filter: conjunction(exprs.by_ref().take(end - start).collect())?,
            conjuncts: end - start,
        });
        start = end;
    }
    Ok(stages)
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

/// Prefer more estimated rejected rows per compressed byte.
pub(super) fn sort_predicates<'a>(
    predicates: &mut [Expr<String>],
    rows: u64,
    stats: impl Fn(&String) -> Option<(u64, Option<&'a ColumnStatistics>)>,
) {
    for group in predicates.split_mut(|expr| !can_reorder(expr)) {
        group.sort_by_cached_key(|expr| {
            let mut bytes = 0u64;
            let mut rejected = 0.5;
            for name in expr.column_refs().keys() {
                let Some((size, stat)) = stats(name) else {
                    return Reverse(F64::from(0.0));
                };
                bytes = bytes.saturating_add(size);
                if let Some(rate) = rejection(expr, stat, rows) {
                    rejected = rate;
                }
            }
            let score = rejected / bytes.max(1) as f64;
            Reverse(F64::from(score))
        });
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn filter_early_stages(
    stages: &mut [EarlyStage],
    part: &FuseBlockPartInfo,
    chunks: &mut HashMap<ColumnId, DataItem>,
    shared: &HashSet<ColumnId>,
    candidates: Option<Bitmap>,
    exact: bool,
    threshold: u64,
    batch_rows: Option<usize>,
) -> Result<EarlyBatchesOutput> {
    let mut output = EarlyBatchesOutput {
        selection: candidates,
        retained: None,
        bytes: 0,
    };
    for (i, stage) in stages.iter_mut().enumerate() {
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
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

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
