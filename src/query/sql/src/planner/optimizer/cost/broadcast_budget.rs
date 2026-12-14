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

use std::collections::HashMap;
use std::collections::HashSet;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::types::*;

use crate::optimizer::ir::*;
use crate::plans::*;
use crate::*;

const GIB: u64 = 1 << 30;

#[derive(Default)]
struct SubtreeSummary {
    column_types: HashMap<Symbol, DataType>,
    /// `(avg_row_bytes, avg_col_bytes)` estimated from scanned table stats.
    column_widths: HashMap<Symbol, (f64, f64)>,
    has_filter: bool,
    has_join: bool,
    base_rows: Option<f64>,
}

fn ty_width(ty: &DataType) -> (f64, u8) {
    use DataType::*;
    use NumberDataType::*;
    let w = |t| ty_width(t).0;
    match ty {
        Null | EmptyArray | EmptyMap | Boolean | Number(Int8 | UInt8) => (1.0, 0),
        Number(Int16 | UInt16) => (2.0, 0),
        Number(Int32 | UInt32 | Float32) | Date => (4.0, 0),
        Number(_) | Timestamp | TimestampTz | TimestampNtz | Interval => (8.0, 0),
        Decimal(_) => (16.0, 0),
        String | Binary => (64.0, 1),
        StageLocation => (64.0, 0),
        Variant => (4096.0, 2),
        Array(i) => ((32.0 + 4.0 * w(i)).max(128.0), 2),
        Map(i) => ((64.0 + 4.0 * w(i)).max(256.0), 2),
        Tuple(fs) => (fs.iter().map(w).sum::<f64>().max(32.0), 2),
        Nullable(i) => {
            let (width, kind) = ty_width(i);
            (1.0 + width, kind)
        }
        Bitmap | Geometry | Geography => (256.0, 2),
        Vector(_) => (512.0, 2),
        _ => (32.0, 0),
    }
}

fn record_scan(scan: &Scan, sum: &mut SubtreeSummary) -> Option<f64> {
    let has_preds = |p: &Option<Vec<ScalarExpr>>| p.as_ref().is_some_and(|v| !v.is_empty());
    let has_scan_filter = scan.prewhere.is_some() || has_preds(&scan.push_down_predicates);
    sum.has_filter |= has_scan_filter || has_preds(&scan.secure_predicates);
    let st = &scan.statistics;
    for (&col, ty) in &st.column_data_types {
        sum.column_types.entry(col).or_insert_with(|| ty.clone());
    }
    let ts = st.table_stats.as_ref();
    let rows = ts.and_then(|s| s.num_rows);
    if let Some((num_rows, data_size)) = rows
        .zip(ts.and_then(|s| s.data_size))
        .filter(|&(r, b)| r > 0 && b > 0)
    {
        let avg_row_bytes = data_size as f64 / num_rows as f64;
        let num_cols = st.total_table_columns.max(st.column_data_types.len());
        let avg_col_bytes =
            (avg_row_bytes / num_cols.max(scan.columns.len()).max(1) as f64).max(1.0);
        for &col in &scan.columns {
            let entry = sum
                .column_widths
                .entry(col)
                .or_insert((avg_row_bytes, avg_col_bytes));
            *entry = (entry.0.max(avg_row_bytes), entry.1.max(avg_col_bytes));
        }
    }
    let row_count = rows.map(|r| r as f64);
    let limit = scan.limit.map(|x| x as f64);
    row_count
        .zip(limit)
        .map(|(r, l)| r.min(l))
        .or(row_count)
        .or(limit)
}

fn combine_join_rows(join_type: JoinType, left: Option<f64>, right: Option<f64>) -> Option<f64> {
    use JoinType::*;
    match join_type {
        Inner | LeftSemi | RightSemi | InnerAny => {
            left.zip(right).map(|(a, b)| a.min(b)).or(left).or(right)
        }
        Right | RightAnti | RightMark | RightSingle | RightAny | RightAsof => right,
        Full | FullAsof => left.zip(right).map(|(a, b)| a + b),
        Cross => left.zip(right).map(|(a, b)| a * b),
        _ => left,
    }
}

fn apply_limit_rows(child_rows: Option<f64>, limit: Option<usize>) -> Option<f64> {
    limit.map_or(child_rows, |n| {
        Some(child_rows.map_or(n as f64, |v| v.min(n as f64)))
    })
}

fn walk_logical_op<C>(
    op: &RelOperator,
    children: &[C],
    sum: &mut SubtreeSummary,
    walk_child: &mut impl FnMut(&C, &mut SubtreeSummary) -> Option<f64>,
) -> Option<f64> {
    match op {
        RelOperator::Scan(s) => record_scan(s, sum),
        RelOperator::ConstantTableScan(s) => Some(s.num_rows as f64),
        RelOperator::DummyTableScan(_) => Some(1.0),
        RelOperator::Filter(_) => {
            sum.has_filter = true;
            children.first().and_then(|c| walk_child(c, sum))
        }
        RelOperator::EvalScalar(e) => {
            for item in &e.items {
                sum.column_types
                    .entry(item.index)
                    .or_insert_with(|| item.scalar.data_type().into_owned());
            }
            children.first().and_then(|c| walk_child(c, sum))
        }
        RelOperator::Limit(l) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            apply_limit_rows(rows, l.limit)
        }
        RelOperator::TopN(t) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            apply_limit_rows(rows, Some(t.limit))
        }
        RelOperator::Aggregate(a) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            if a.group_items.is_empty() {
                Some(1.0)
            } else {
                rows
            }
        }
        RelOperator::UnionAll(_) => children
            .iter()
            .try_fold(0.0, |acc, c| Some(acc + walk_child(c, sum)?)),
        RelOperator::Join(j) => {
            sum.has_join = true;
            let left = children.first().and_then(|c| walk_child(c, sum));
            let right = children.get(1).and_then(|c| walk_child(c, sum));
            combine_join_rows(j.join_type, left, right)
        }
        RelOperator::Sort(_)
        | RelOperator::Window(_)
        | RelOperator::WindowGroup(_)
        | RelOperator::Udf(_)
        | RelOperator::AsyncFunction(_) => children.first().and_then(|c| walk_child(c, sum)),
        _ => None,
    }
}

fn walk_physical_op<C>(
    op: &PhysicalRelOperator,
    children: &[C],
    sum: &mut SubtreeSummary,
    walk_child: &mut impl FnMut(&C, &mut SubtreeSummary) -> Option<f64>,
) -> Option<f64> {
    match op {
        PhysicalRelOperator::Scan(s) => record_scan(s, sum),
        PhysicalRelOperator::ConstantTableScan(s) => Some(s.num_rows as f64),
        PhysicalRelOperator::DummyTableScan(_) => Some(1.0),
        PhysicalRelOperator::Filter(_) => {
            sum.has_filter = true;
            children.first().and_then(|c| walk_child(c, sum))
        }
        PhysicalRelOperator::EvalScalar(e) => {
            for item in &e.items {
                sum.column_types
                    .entry(item.index)
                    .or_insert_with(|| item.scalar.data_type().into_owned());
            }
            children.first().and_then(|c| walk_child(c, sum))
        }
        PhysicalRelOperator::Limit(l) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            apply_limit_rows(rows, l.limit)
        }
        PhysicalRelOperator::TopN(t) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            apply_limit_rows(rows, Some(t.limit))
        }
        PhysicalRelOperator::Aggregate(a) => {
            let rows = children.first().and_then(|c| walk_child(c, sum));
            if a.aggregate.group_items.is_empty() {
                Some(1.0)
            } else {
                rows
            }
        }
        PhysicalRelOperator::UnionAll(_) => children
            .iter()
            .try_fold(0.0, |acc, c| Some(acc + walk_child(c, sum)?)),
        PhysicalRelOperator::Join(j) => {
            sum.has_join = true;
            let left = children.first().and_then(|c| walk_child(c, sum));
            let right = children.get(1).and_then(|c| walk_child(c, sum));
            combine_join_rows(j.join_type, left, right)
        }
        PhysicalRelOperator::Sort(_)
        | PhysicalRelOperator::Window(_)
        | PhysicalRelOperator::WindowGroup(_)
        | PhysicalRelOperator::Udf(_)
        | PhysicalRelOperator::AsyncFunction(_)
        | PhysicalRelOperator::Exchange(_) => children.first().and_then(|c| walk_child(c, sum)),
        _ => None,
    }
}

#[recursive::recursive]
fn walk_p(expr: &PExpr, sum: &mut SubtreeSummary) -> Option<f64> {
    let children: Vec<_> = expr.children().collect();
    walk_physical_op(expr.plan(), &children, sum, &mut |c, s| walk_p(c, s))
}

#[recursive::recursive]
fn walk_s(expr: &SExpr, sum: &mut SubtreeSummary) -> Option<f64> {
    let children: Vec<_> = expr.children().collect();
    walk_logical_op(expr.plan(), &children, sum, &mut |c, s| walk_s(c, s))
}

#[recursive::recursive]
fn walk_m(
    memo: &Memo,
    group_id: IndexType,
    visited: &mut HashSet<IndexType>,
    sum: &mut SubtreeSummary,
) -> Option<f64> {
    use MemoOperator::*;
    use PhysicalRelOperator::Exchange;
    if !visited.insert(group_id) {
        return None;
    }
    let m_exprs = &memo.group(group_id).ok()?.m_exprs;
    let is_exchange = |e: &MExpr| matches!(&e.plan, Physical(p) if matches!(**p, Exchange(_)));
    let logical = m_exprs.iter().find(|e| e.plan.is_logical());
    let chosen = logical
        .or_else(|| m_exprs.iter().find(|e| !is_exchange(e)))
        .or(m_exprs.first())?;
    let res = match &chosen.plan {
        Logical(op) => walk_logical_op(op.as_ref(), &chosen.children, sum, &mut |&c, s| {
            walk_m(memo, c, visited, s)
        }),
        Physical(op) => walk_physical_op(op.as_ref(), &chosen.children, sum, &mut |&c, s| {
            walk_m(memo, c, visited, s)
        }),
    };
    visited.remove(&group_id);
    res
}

fn eval_budget(
    jt: JoinType,
    cs: &ColumnSet,
    st: &StatInfo,
    sum: &SubtreeSummary,
    mem: u64,
) -> (bool, f64) {
    use JoinType::*;
    let (mut bytes, mut max_w, mut wide) = (16.0_f64, 0.0_f64, cs.len() >= 32);
    for col in cs {
        let (avg_row_bytes, avg_col_bytes) =
            sum.column_widths.get(col).copied().unwrap_or((0.0, 0.0));
        let str_bytes = |default_w| {
            if avg_col_bytes > 0.0 {
                avg_col_bytes.max(8.0)
            } else {
                default_w
            }
        };
        let (col_bytes, wide_row) = match (
            sum.column_types.get(col),
            st.statistics.column_stats.get(col),
        ) {
            (Some(ty), _) => {
                let (w, kind) = ty_width(ty);
                wide |= kind == 2;
                let b = if kind == 1 { str_bytes(w) } else { w };
                (b, if kind == 2 { avg_row_bytes } else { 0.0 })
            }
            (None, Some(ColumnStat::Bytes { .. })) => (str_bytes(64.0), 0.0),
            (None, Some(_)) => (8.0, 0.0),
            (None, None) => (16.0, avg_row_bytes),
        };
        bytes += col_bytes;
        max_w = max_w.max(wide_row);
    }
    let row_bytes = bytes.max(max_w);
    let wide = wide || row_bytes >= 512.0;
    let is_right = matches!(jt, Right | RightAnti | RightSemi);
    let est = st.cardinality.max(0.0);
    if is_right
        && est == 0.0
        && st.statistics.precise_cardinality.is_none()
        && sum.base_rows.is_none()
    {
        return (false, 0.0);
    }
    let base_rows = sum
        .base_rows
        .filter(|&v| v > 0.0 && st.statistics.precise_cardinality.is_none());
    let eff = match base_rows {
        Some(b) if est == 0.0 => (b * if is_right { 0.05 } else { 0.01 }).max(1.0),
        Some(b) if is_right && (sum.has_filter || sum.has_join) => est.max(b * 0.05),
        Some(b) if wide && sum.has_filter => est.max(b * 0.01),
        _ => est,
    };
    let (div, lo, hi, default_cap) = match (is_right, wide) {
        (true, _) => (16, 64 << 20, 2 * GIB, GIB),
        (false, true) => (4, 8 * GIB, 16 * GIB, 8 * GIB),
        (false, false) => (2, 8 * GIB, 16 * GIB, 8 * GIB),
    };
    let cap = if mem > 0 {
        (mem / div).min(hi)
    } else {
        default_cap.clamp(lo, hi)
    };
    (eff * row_bytes <= cap as f64, eff)
}

pub(crate) fn eval_bcast(c: &dyn TableContext, r: &RelExpr, join: &Join) -> Result<(bool, f64)> {
    let s = c.get_settings();
    let sc = StatContext::new(c.get_function_context()?, &s);
    let bstat = r.derive_cardinality_child(1, &sc)?;
    let bprop = r.derive_relational_prop_child(1)?;
    let required_build_cols = match r {
        RelExpr::MExpr { expr, memo } | RelExpr::OptContext { expr, memo, .. } => memo
            .group(expr.group_index)
            .ok()
            .and_then(|g| g.required_columns.as_subset())
            .map(|parent_req| {
                let mut required = join.build_required_columns(parent_req);
                required.retain(|col| bprop.output_columns.contains(col));
                required
            }),
        RelExpr::PExpr { .. } | RelExpr::SExpr { .. } => None,
    };
    let mut sum = SubtreeSummary::default();
    sum.base_rows = match r {
        RelExpr::PExpr { expr } => expr.child(1).ok().and_then(|x| walk_p(x, &mut sum)),
        RelExpr::SExpr { expr } => expr.child(1).ok().and_then(|x| walk_s(x, &mut sum)),
        RelExpr::MExpr { expr, memo } | RelExpr::OptContext { expr, memo, .. } => expr
            .children
            .get(1)
            .and_then(|&g| walk_m(memo, g, &mut HashSet::new(), &mut sum)),
    };
    let cs = required_build_cols
        .as_ref()
        .unwrap_or(&bprop.output_columns);
    let mem = s.get_max_memory_usage()?;
    Ok(eval_budget(join.join_type, cs, &bstat, &sum, mem))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_broadcast_build_width_and_budget_guards() {
        use DataType::*;
        use JoinType::*;
        let i64t = Number(NumberDataType::Int64);
        assert!(ty_width(&Variant) == (4096.0, 2) && ty_width(&i64t) == (8.0, 0));
        let chk = |s: &SubtreeSummary, cs: &ColumnSet, jt, cardinality, precise_cardinality| {
            let statistics = crate::optimizer::ir::Statistics {
                precise_cardinality,
                ..Default::default()
            };
            let st = StatInfo {
                cardinality,
                statistics,
            };
            eval_budget(jt, cs, &st, s, 32 * GIB).0
        };
        let (s1, s2) = (Symbol::new(1), Symbol::new(2));
        let (c12, c30) = (
            ColumnSet::from([s1, s2]),
            (50..80).map(Symbol::new).collect(),
        );
        let mut s = SubtreeSummary {
            has_filter: true,
            base_rows: Some(508e6),
            ..Default::default()
        };
        s.column_types.extend([(s1, i64t.clone()), (s2, Variant)]);
        s.column_widths.insert(s2, (32_768.0, 16_384.0));
        assert!(!chk(&s, &c12, Inner, 0.0, None) && !chk(&s, &c12, Right, 17.12e6, None));
        assert!(!chk(&s, &c12, Right, 0.0, None));
        s.has_filter = false;
        s.base_rows = Some(100e3);
        s.column_types.insert(s2, String);
        s.column_widths.insert(s2, (48.0, 24.0));
        assert!(chk(&s, &c12, Right, 100e3, Some(100_000)));
        s = SubtreeSummary {
            has_join: true,
            base_rows: Some(164e3),
            ..Default::default()
        };
        assert!(chk(&s, &c30, Right, 164e3, None));

        // Explicit low `max_memory_usage` (32 MiB -> 2 MiB RIGHT* cap) must NOT be raised to the
        // 64 MiB default floor, rejecting a 48 MiB estimated build (`1e6` rows * ~48 B).
        let mut s_low = SubtreeSummary {
            base_rows: Some(1e6),
            ..Default::default()
        };
        s_low.column_types.extend([(s1, i64t), (s2, String)]);
        s_low.column_widths.insert(s2, (24.0, 24.0));
        let st_1m = StatInfo {
            cardinality: 1e6,
            statistics: crate::optimizer::ir::Statistics::default(),
        };
        assert!(eval_budget(Right, &c12, &st_1m, &s_low, 32 * GIB).0);
        assert!(!eval_budget(Right, &c12, &st_1m, &s_low, 32 << 20).0);

        // Unknown build cardinality (`est = 0`, `precise_cardinality = None`, `base_rows = None`,
        // e.g. an unindexed stage source) must refuse non-spillable broadcast RIGHT*, while a
        // proven-empty build (`precise_cardinality = Some(0)`) remains eligible.
        let s_unknown = SubtreeSummary::default();
        let st_unknown = StatInfo {
            cardinality: 0.0,
            statistics: crate::optimizer::ir::Statistics::default(),
        };
        assert!(!eval_budget(Right, &c12, &st_unknown, &s_unknown, 32 * GIB).0);
        assert!(!eval_budget(RightAnti, &c12, &st_unknown, &s_unknown, 32 * GIB).0);
        assert!(!eval_budget(RightSemi, &c12, &st_unknown, &s_unknown, 32 * GIB).0);
        let st_empty = StatInfo {
            cardinality: 0.0,
            statistics: crate::optimizer::ir::Statistics {
                precise_cardinality: Some(0),
                ..Default::default()
            },
        };
        assert!(eval_budget(Right, &c12, &st_empty, &s_unknown, 32 * GIB).0);

        // Deeply nested alternating `Nullable(Array(Nullable(...)))` must evaluate linearly.
        let mut deep = Number(NumberDataType::Int64);
        for _ in 0..40 {
            deep = Nullable(Box::new(Array(Box::new(Nullable(Box::new(deep))))));
        }
        let (deep_w, deep_kind) = ty_width(&deep);
        assert!(deep_w > 0.0 && deep_kind == 2);

        // Spillable narrow builds use the `mem / 2` cap (up to 16 GiB), while wide spillable
        // builds keep the stricter `mem / 4` cap.
        let mut s_narrow = SubtreeSummary {
            has_filter: true,
            base_rows: Some(6e9),
            ..Default::default()
        };
        s_narrow
            .column_types
            .extend([(s1, Number(NumberDataType::Int64)), (s2, String)]);
        s_narrow.column_widths.insert(s2, (200.0, 12.5));
        let st_227m = StatInfo {
            cardinality: 227e6,
            statistics: crate::optimizer::ir::Statistics::default(),
        };
        // 227M * (16 + 8 + 12.5) B ≈ 7.73 GiB: fits in 25 GiB / 2 (12.5 GiB), rejected at 10 GiB / 2 (5 GiB).
        assert!(eval_budget(Inner, &c12, &st_227m, &s_narrow, 25 * GIB).0);
        assert!(!eval_budget(Inner, &c12, &st_227m, &s_narrow, 10 * GIB).0);
    }
}
