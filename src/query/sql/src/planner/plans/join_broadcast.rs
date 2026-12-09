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

const G: u64 = 1 << 30;
type M<V> = HashMap<Symbol, V>;
#[derive(Default)]
struct Summary(M<DataType>, M<(f64, f64)>, bool, bool, Option<f64>);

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
        Nullable(i) => (1.0 + ty_width(i).0, ty_width(i).1),
        Bitmap | Geometry | Geography => (256.0, 2),
        Vector(_) => (512.0, 2),
        _ => (32.0, 0),
    }
}
fn record_scan(scan: &Scan, sum: &mut Summary) -> Option<f64> {
    let has = |p: &Option<Vec<ScalarExpr>>| p.as_ref().is_some_and(|v| !v.is_empty());
    let f = scan.prewhere.is_some() || has(&scan.push_down_predicates);
    sum.2 |= f || has(&scan.secure_predicates);
    let st = &scan.statistics;
    for (&c, ty) in &st.column_data_types {
        sum.0.entry(c).or_insert_with(|| ty.clone());
    }
    let ts = st.table_stats.as_ref();
    let rows = ts.and_then(|s| s.num_rows);
    let rb = rows.zip(ts.and_then(|s| s.data_size));
    if let Some((r, b)) = rb.filter(|&(r, b)| r > 0 && b > 0) {
        let ar = b as f64 / r as f64;
        let nc = st.total_table_columns.max(st.column_data_types.len());
        let ac = (ar / nc.max(scan.columns.len()).max(1) as f64).max(1.0);
        for &c in &scan.columns {
            let e = sum.1.entry(c).or_insert((ar, ac));
            *e = (e.0.max(ar), e.1.max(ac));
        }
    }
    let (rf, l) = (rows.map(|r| r as f64), scan.limit.map(|x| x as f64));
    rf.zip(l).map(|(r, l)| r.min(l)).or(rf).or(l)
}
macro_rules! walk_op {
    (p $op:expr, $sum:expr, $ch:expr, |$c:ident| $go:expr) => { walk_op!(@b $op, PhysicalRelOperator, |a: &PhysicalAggregate| a.aggregate.group_items.is_empty(), $sum, $ch, |$c| $go, PhysicalRelOperator::Exchange(_)) };
    (l $op:expr, $sum:expr, $ch:expr, |$c:ident| $go:expr) => { walk_op!(@b $op, RelOperator, |a: &Aggregate| a.group_items.is_empty(), $sum, $ch, |$c| $go) };
    (@b $op:expr, $ns:ident, $eg:expr, $sum:expr, $ch:expr, |$c:ident| $go:expr $(, $ex:pat)?) => {{
        use JoinType::*; let ch = $ch; macro_rules! c0 { () => { ch.first().and_then(|$c| $go) }; }
        match $op {
            $ns::Scan(s) => record_scan(s, $sum), $ns::ConstantTableScan(s) => Some(s.num_rows as f64), $ns::DummyTableScan(_) => Some(1.0),
            $ns::Filter(_) => { $sum.2 = true; c0!() } $ns::EvalScalar(e) => { for it in &e.items { $sum.0.entry(it.index).or_insert_with(|| it.scalar.data_type().into_owned()); } c0!() }
            $ns::Limit(l) => { let c = c0!(); l.limit.map_or(c, |n| Some(c.map_or(n as f64, |v| v.min(n as f64)))) } $ns::TopN(t) => Some(c0!().map_or(t.limit as f64, |v| v.min(t.limit as f64))),
            $ns::Aggregate(a) => { let c = c0!(); if $eg(a) { Some(1.0) } else { c } } $ns::UnionAll(_) => ch.iter().try_fold(0.0, |acc, $c| Some(acc + $go?)),
            $ns::Join(j) => { $sum.3 = true; let (l, r) = (c0!(), ch.get(1).and_then(|$c| $go)); match j.join_type {
                Inner | LeftSemi | RightSemi | InnerAny => l.zip(r).map(|(a, b)| a.min(b)).or(l).or(r),
                Right | RightAnti | RightMark | RightSingle | RightAny | RightAsof => r,
                Full | FullAsof => l.zip(r).map(|(a, b)| a + b), Cross => l.zip(r).map(|(a, b)| a * b), _ => l,
            }}
            $ns::Sort(_) | $ns::Window(_) | $ns::WindowGroup(_) | $ns::Udf(_) | $ns::AsyncFunction(_) $(| $ex)? => c0!(), _ => None,
        }
    }};
}
#[recursive::recursive]
fn walk_p(e: &PExpr, s: &mut Summary) -> Option<f64> {
    walk_op!(p e.plan(), s, e.children().collect::<Vec<_>>(), |c| walk_p(c, s))
}
#[recursive::recursive]
fn walk_s(e: &SExpr, s: &mut Summary) -> Option<f64> {
    walk_op!(l e.plan(), s, e.children().collect::<Vec<_>>(), |c| walk_s(c, s))
}
#[recursive::recursive]
fn walk_m(m: &Memo, g: IndexType, v: &mut HashSet<IndexType>, s: &mut Summary) -> Option<f64> {
    use MemoOperator::*;
    use PhysicalRelOperator::Exchange;
    if !v.insert(g) {
        return None;
    }
    let ms = &m.group(g).ok()?.m_exprs;
    let ex = |e: &MExpr| matches!(&e.plan, Physical(p) if matches!(**p, Exchange(_)));
    let log = ms.iter().find(|e| e.plan.is_logical());
    let me = log.or_else(|| ms.iter().find(|e| !ex(e))).or(ms.first())?;
    let res = match &me.plan {
        Logical(o) => walk_op!(l o.as_ref(), s, &me.children, |c| walk_m(m, *c, v, s)),
        Physical(o) => walk_op!(p o.as_ref(), s, &me.children, |c| walk_m(m, *c, v, s)),
    };
    v.remove(&g);
    res
}
fn eval_budget(jt: JoinType, cs: &ColumnSet, st: &StatInfo, s: &Summary, mem: u64) -> (bool, f64) {
    use JoinType::*;
    let (mut bytes, mut max_w, mut wide) = (16.0_f64, 0.0_f64, cs.len() >= 32);
    for col in cs {
        let (r_b, c_b) = s.1.get(col).copied().unwrap_or((0.0, 0.0));
        let sb = |d| if c_b > 0.0 { c_b.max(8.0) } else { d };
        let (b, wr) = match (s.0.get(col), st.statistics.column_stats.get(col)) {
            (Some(ty), _) => {
                let (w, k) = ty_width(ty);
                wide |= k == 2;
                let b = if k == 1 { sb(w) } else { w };
                (b, if k == 2 { r_b } else { 0.0 })
            }
            (None, Some(ColumnStat::Bytes { .. })) => (sb(64.0), 0.0),
            (None, Some(_)) => (8.0, 0.0),
            (None, None) => (16.0, r_b),
        };
        bytes += b;
        max_w = max_w.max(wr);
    }
    let row = bytes.max(max_w);
    let wide = wide || row >= 512.0;
    let right = matches!(jt, Right | RightAnti | RightSemi);
    let est = st.cardinality.max(0.0);
    let b =
        s.4.filter(|&v| v > 0.0 && st.statistics.precise_cardinality.is_none());
    let eff = match b {
        Some(b) if est == 0.0 => (b * if right { 0.05 } else { 0.01 }).max(1.0),
        Some(b) if right && (s.2 || s.3) => est.max(b * 0.05),
        Some(b) if wide && s.2 => est.max(b * 0.01),
        _ => est,
    };
    let (d, lo, hi, def) = match right {
        true => (16, 64 << 20, 2 * G, G),
        false => (4, 8 * G, 16 * G, 8 * G),
    };
    let cap = if mem > 0 { mem / d } else { def };
    (eff * row <= cap.clamp(lo, hi) as f64, eff)
}
pub(crate) fn eval_bcast(c: &dyn TableContext, r: &RelExpr, j: JoinType) -> Result<(bool, f64)> {
    let s = c.get_settings();
    let sc = StatContext::new(c.get_function_context()?, &s);
    let bstat = r.derive_cardinality_child(1, &sc)?;
    let bprop = r.derive_relational_prop_child(1)?;
    let mut sum = Summary::default();
    sum.4 = match r {
        RelExpr::PExpr { expr } => expr.child(1).ok().and_then(|x| walk_p(x, &mut sum)),
        RelExpr::SExpr { expr } => expr.child(1).ok().and_then(|x| walk_s(x, &mut sum)),
        RelExpr::MExpr { expr, memo } | RelExpr::OptContext { expr, memo, .. } => expr
            .children
            .get(1)
            .and_then(|&g| walk_m(memo, g, &mut HashSet::new(), &mut sum)),
    };
    let (cs, mem) = (&bprop.output_columns, s.get_max_memory_usage()?);
    Ok(eval_budget(j, cs, &bstat, &sum, mem))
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
        let chk = |s: &Summary, cs: &ColumnSet, jt, cardinality, precise_cardinality| {
            let statistics = crate::optimizer::ir::Statistics {
                precise_cardinality,
                ..Default::default()
            };
            let st = StatInfo {
                cardinality,
                statistics,
            };
            eval_budget(jt, cs, &st, s, 32 * G).0
        };
        let (s1, s2) = (Symbol::new(1), Symbol::new(2));
        let (c12, c30) = (
            ColumnSet::from([s1, s2]),
            (50..80).map(Symbol::new).collect(),
        );
        let mut s = Summary::default();
        (s.2, s.4) = (true, Some(508e6));
        s.0.extend([(s1, i64t), (s2, Variant)]);
        s.1.insert(s2, (32_768.0, 16_384.0));
        assert!(!chk(&s, &c12, Inner, 0.0, None) && !chk(&s, &c12, Right, 17.12e6, None));
        assert!(!chk(&s, &c12, Right, 0.0, None));
        (s.2, s.4) = (false, Some(100e3));
        s.0.insert(s2, String);
        s.1.insert(s2, (48.0, 24.0));
        assert!(chk(&s, &c12, Right, 100e3, Some(100_000)));
        s = Summary::default();
        (s.3, s.4) = (true, Some(164e3));
        assert!(chk(&s, &c30, Right, 164e3, None));
    }
}
