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

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_common_expression::*;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::plans::MatchedEvaluator;
pub(super) use databend_common_sql::plans::all_matched_clauses_guarded;
pub(super) use databend_common_sql::plans::extend_required_eager_guard_columns;
use databend_common_sql::*;

pub(super) fn build_matched_pre_filter(
    fctx: &FunctionContext,
    evs: &[MatchedEvaluator],
    schema: &DataSchema,
) -> Result<Option<RemoteExpr>> {
    use type_check::check_function;
    if evs.is_empty() || evs.iter().any(|e| e.condition.is_none()) {
        return Ok(None);
    }
    let mut conds = Vec::with_capacity(evs.len());
    for ev in evs {
        let cond = ev.condition.as_ref().unwrap();
        let mut used = BTreeSet::new();
        cond.collect_used_columns(&mut used);
        let miss = used.iter().any(|c| !schema.has_field(&c.to_string()));
        if cond.depends_on_other_rows()
            || ev.update_depends_on_other_rows()
            || (evs.len() > 1 && !cond.is_deterministic())
            || miss
        {
            return Ok(None);
        }
        let expr = cond.type_check_in(schema)?;
        conds.push(executor::prepare_short_circuit_filter_expr(expr)?);
    }
    let bf = &BUILTIN_FUNCTIONS;
    let expr = if conds.len() == 1 {
        conds.pop().unwrap()
    } else {
        // Build variadic `if(c_0, true, c_1, true, ..., c_{n-1})` instead of `or_filters` so
        // `SelectExprBuilder` keeps it as a `SelectExpr::Leaf` and `Selector`/`Evaluator::eval_if`
        // short-circuits strictly left-to-right without `FilterPermutation` reordering across blocks.
        let t = Expr::constant(Scalar::Boolean(true), Some(DataType::Boolean));
        let last = conds.pop().unwrap();
        let mut args = Vec::with_capacity(conds.len() * 2 + 1);
        for c in conds {
            args.push(c);
            args.push(t.clone());
        }
        args.push(last);
        check_function(None, "if", &[], args, bf)?
    };
    let c = std::borrow::Cow::Owned(expr);
    Ok(Some(ConstantFolder::fold(c, fctx, bf).0.as_remote_expr()))
}
pub(super) fn computed_field_indices(schema: &TableSchema) -> BTreeSet<FieldIndex> {
    let f = |(i, c): (usize, &TableField)| c.computed_expr().is_some().then_some(i);
    schema.fields().iter().enumerate().filter_map(f).collect()
}
pub(super) fn prune_lazy_columns(
    raw: Option<ColumnSet>,
    evs: &[MatchedEvaluator],
    fmap: &BTreeMap<FieldIndex, Symbol>,
    computed: &BTreeSet<FieldIndex>,
    in_schema: &DataSchema,
    pre_guard: bool,
    direct_update: bool,
) -> Option<ColumnSet> {
    let cols = raw?;
    let mut needed = BTreeSet::new();
    for ev in evs {
        if !pre_guard && let Some(c) = &ev.condition {
            c.collect_used_columns(&mut needed);
        }
        for rhs in ev.update.iter().flat_map(|u| u.values()) {
            rhs.collect_used_columns(&mut needed);
        }
    }
    if evs.iter().any(|e| e.update.is_some()) {
        let over = direct_update.then(|| evs[0].update.as_ref()).flatten();
        for (idx, &sym) in fmap {
            let skip = computed.contains(idx) || over.is_some_and(|u| u.contains_key(idx));
            if !skip {
                needed.insert(sym);
            }
        }
    }
    let keep = |i: &Symbol| needed.contains(i) && !in_schema.has_field(&i.to_string());
    let out: ColumnSet = cols.into_iter().filter(keep).collect();
    (!out.is_empty()).then_some(out)
}
#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_column::bitmap::Bitmap as Bmp;
    use databend_common_expression::types::*;
    use databend_common_sql::binder::MutationStrategy;
    use databend_common_sql::plans::FunctionCall;
    use databend_common_sql::plans::*;

    use super::*;
    #[test]
    fn test_guard_pre_filter_and_lazy_pruning() {
        use DataType::*;
        use MutationStrategy::*;
        let col = |s, ty| {
            let (sym, bt, v) = (Symbol::new(s), Box::new(ty), Visibility::Visible);
            let column = ColumnBindingBuilder::new("c".into(), sym, bt, v).build();
            ScalarExpr::BoundColumnRef(BoundColumnRef { span: None, column })
        };
        let ev = |condition, u: &[(usize, usize)]| {
            let f = |&(k, s)| (k, col(s, String));
            let update = (!u.is_empty()).then(|| u.iter().map(f).collect());
            MatchedEvaluator { condition, update }
        };
        let (i64t, fctx) = (Number(NumberDataType::Int64), FunctionContext::default());
        let bc = Some(col(10, Boolean));
        let (g, u) = ([ev(bc.clone(), &[])], [ev(None, &[])]);
        let miss = [ev(Some(col(99, Boolean)), &[])];
        let ok = all_matched_clauses_guarded;
        assert!(ok(&MatchedOnly, &g) && ok(&MixedMatched, &g));
        assert!(!ok(&NotMatchedOnly, &g) && !ok(&MatchedOnly, &u));
        let pf = |e: &[MatchedEvaluator], s| build_matched_pre_filter(&fctx, e, s).unwrap();
        let sc = DataSchema::new(vec![DataField::new("10", i64t.clone())]);
        assert!(pf(&u, &sc).is_none() && pf(&miss, &sc).is_none());
        let lit = |v| {
            let value = Scalar::Number(NumberScalar::Int64(v));
            ScalarExpr::ConstantExpr(ConstantExpr { span: None, value })
        };
        let fc = |n: &str, a| {
            let f = FunctionCall::new(None, n, vec![], a).unwrap();
            ScalarExpr::FunctionCall(f)
        };
        let c1 = fc("eq", vec![col(10, i64t.clone()), lit(0)]);
        let c2 = fc("gt", vec![
            fc("div", vec![lit(10), col(10, i64t.clone())]),
            lit(1),
        ]);
        // Single-clause row-dependent predicate (e.g. `running_difference(col) > 0`) must stay at
        // the matched evaluator and never push before the `_row_id` block-ID shuffle, whereas a
        // single row-local comparison still pushes down.
        let rd = fc("gt", vec![
            fc("running_difference", vec![col(10, i64t.clone())]),
            lit(0),
        ]);
        let rd_ev = [ev(Some(rd), &[])];
        assert!(!ok(&MatchedOnly, &rd_ev) && pf(&rd_ev, &sc).is_none());
        let local_ev = [ev(Some(c1.clone()), &[])];
        assert!(ok(&MatchedOnly, &local_ev) && pf(&local_ev, &sc).is_some());
        // Row-local condition with a row-dependent UPDATE RHS (`SET d = running_difference(col)`)
        // must also decline pre-filtering so physically dropping unmatched rows cannot shift predecessors.
        let rd_rhs = fc("running_difference", vec![col(10, i64t.clone())]);
        let rd_upd_ev = [MatchedEvaluator {
            condition: Some(c1.clone()),
            update: Some(HashMap::from([(0, rd_rhs)])),
        }];
        assert!(!ok(&MatchedOnly, &rd_upd_ev) && pf(&rd_upd_ev, &sc).is_none());

        let pre = pf(&[ev(Some(c1), &[]), ev(Some(c2.clone()), &[])], &sc).unwrap();
        let blk = DataBlock::new_from_columns(vec![Int64Type::from_data(vec![0, 2, 10])]);
        let bf = &BUILTIN_FUNCTIONS;
        let eval = Evaluator::new(&blk, &fctx, bf);
        let exp = Value::Column(Column::Boolean(Bmp::from([true, true, false])));
        assert_eq!(eval.run(&pre.as_expr(bf)).unwrap(), exp);

        // Intra-clause `and` inside a multi-clause `if(...)` pre-filter must also rewrite to
        // `and_filters` so an unclaimed row with `denom = 0` guarded by `denom != 0 AND 10 / denom > 1`
        // short-circuits instead of evaluating `10 / 0` under `Evaluator::eval_if`.
        let sc2 = DataSchema::new(vec![
            DataField::new("10", i64t.clone()),
            DataField::new("11", i64t.clone()),
        ]);
        let flag_c1 = fc("eq", vec![col(11, i64t.clone()), lit(1)]);
        let guarded_c2 = fc("and", vec![
            fc("noteq", vec![col(10, i64t.clone()), lit(0)]),
            c2,
        ]);
        let pre_and = pf(&[ev(Some(flag_c1), &[]), ev(Some(guarded_c2), &[])], &sc2).unwrap();
        let blk_and = DataBlock::new_from_columns(vec![
            Int64Type::from_data(vec![0, 0, 2]),
            Int64Type::from_data(vec![1, 0, 0]),
        ]);
        let eval_and = Evaluator::new(&blk_and, &fctx, bf);
        assert_eq!(
            eval_and.run(&pre_and.as_expr(bf)).unwrap(),
            Value::Column(Column::Boolean(Bmp::from([true, false, true])))
        );

        // Multi-block short-circuit test via SelectExprBuilder: clause 2 parses invalid JSON on
        // rows matched by clause 1; even across multiple blocks (where `or_filters` would swap
        // branch order via `FilterPermutation`), variadic `if` must short-circuit strictly left-to-right.
        let sc_json = DataSchema::new(vec![
            DataField::new("10", i64t.clone()),
            DataField::new("20", String),
        ]);
        let str_lit = |v: &str| {
            let value = Scalar::String(v.to_string());
            ScalarExpr::ConstantExpr(ConstantExpr { span: None, value })
        };
        let jc1 = fc("eq", vec![col(10, i64t.clone()), lit(1)]);
        let parsed = fc("parse_json", vec![col(20, String)]);
        let field_x = fc("get", vec![parsed, str_lit("x")]);
        let cast_x = ScalarExpr::CastExpr(CastExpr {
            span: None,
            is_try: false,
            argument: Box::new(field_x),
            target_type: Box::new(Nullable(Box::new(i64t))),
        });
        let jc2 = fc("gt", vec![cast_x, lit(0)]);
        let jpre = pf(&[ev(Some(jc1), &[]), ev(Some(jc2), &[])], &sc_json).unwrap();
        let jexpr = jpre.as_expr(bf);
        let mut filter_exec = filter::FilterExecutor::new(jexpr, fctx, 3, None, bf, true);
        for _ in 0..8 {
            let jblk = DataBlock::new_from_columns(vec![
                Int64Type::from_data(vec![1, 2, 2]),
                StringType::from_data(vec!["not-valid-json{", r#"{"x":5}"#, r#"{"x":-1}"#]),
            ]);
            let filtered = filter_exec.filter(jblk).unwrap();
            assert_eq!(filtered.num_rows(), 2);
        }
        let ce = Some(ComputedExpr::Stored("p".into()));
        let tf = |i| TableField::new(&format!("c{i}"), TableDataType::String);
        let fs = vec![tf(0), tf(1), tf(2), tf(3).with_computed_expr(ce)];
        let comp = computed_field_indices(&TableSchema::new(fs));
        let fmap: BTreeMap<_, _> = (0..4).map(|i| (i, Symbol::new(10 + i))).collect();
        let raw = Some(BTreeSet::from_iter((11..14).map(Symbol::new)));
        let sy = |v: &[usize]| (!v.is_empty()).then(|| v.iter().map(|&i| Symbol::new(i)).collect());
        assert_eq!(comp, BTreeSet::from([3]));
        type Upd<'a> = &'a [(usize, usize)];
        let cases: &[(&[Upd], bool, &[usize])] = &[
            (&[&[(1, 1)]], true, &[12]),
            (&[&[(0, 1), (1, 2), (2, 3)]], true, &[]),
            (&[&[]], false, &[]),
            (&[&[], &[(1, 1)]], false, &[11, 12]),
            (&[&[(1, 2), (2, 13)]], true, &[13]),
        ];
        for &(us, d, exp) in cases {
            let es: Vec<_> = us.iter().map(|u| ev(bc.clone(), u)).collect();
            let got = prune_lazy_columns(raw.clone(), &es, &fmap, &comp, &sc, true, d);
            assert_eq!(got, sy(exp));
        }
    }
}
