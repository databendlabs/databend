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

use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::decimal::DecimalSize;

use super::*;
use crate::ColumnBindingBuilder;
use crate::ColumnSet;
use crate::Metadata;
use crate::Symbol;
use crate::Visibility;
use crate::optimizer::optimizers::rule::RulePushDownFilterEvalScalar;
use crate::plans::BoundColumnRef;
use crate::plans::EvalScalar;
use crate::plans::FunctionCall;
use crate::plans::Join;
use crate::plans::ScalarItem;
use crate::plans::Scan;

fn prop_with(cols: &[usize]) -> RelationalProperty {
    let mut output_columns = ColumnSet::new();
    for &c in cols {
        output_columns.insert(Symbol::new(c));
    }
    RelationalProperty {
        output_columns,
        outer_columns: ColumnSet::new(),
        used_columns: ColumnSet::new(),
        orderings: vec![],
        partition_orderings: None,
    }
}

fn col(name: &str, sym: usize, ty: DataType) -> ScalarExpr {
    ScalarExpr::BoundColumnRef(BoundColumnRef {
        span: None,
        column: ColumnBindingBuilder::new(
            name.to_string(),
            Symbol::new(sym),
            Box::new(ty),
            Visibility::Visible,
        )
        .build(),
    })
}

fn scan(table_index: usize, cols: &[usize]) -> SExpr {
    SExpr::create_leaf(Scan {
        table_index,
        columns: cols.iter().copied().map(Symbol::new).collect(),
        ..Default::default()
    })
}

#[test]
fn test_extract_range_condition_normalizes_reversed_operands() -> Result<()> {
    let probe_prop = prop_with(&[0]);
    let build_prop = prop_with(&[1]);
    let p = col("p", 0, DataType::Timestamp);
    let b = col("b", 1, DataType::Timestamp);

    let direct: ScalarExpr =
        FunctionCall::new(None, "gte", vec![], vec![p.clone(), b.clone()])?.into();
    assert_eq!(
        extract_range_condition(&direct, &probe_prop, &build_prop),
        Some((RuntimeFilterOp::Gte, &p, &b))
    );

    // `build <= probe` normalizes to `probe >= build`.
    let reversed: ScalarExpr =
        FunctionCall::new(None, "lte", vec![], vec![b.clone(), p.clone()])?.into();
    assert_eq!(
        extract_range_condition(&reversed, &probe_prop, &build_prop),
        Some((RuntimeFilterOp::Gte, &p, &b))
    );

    // `build < probe` normalizes to `probe > build`.
    let rev_lt: ScalarExpr = FunctionCall::new(None, "lt", vec![], vec![b, p.clone()])?.into();
    assert_eq!(
        extract_range_condition(&rev_lt, &probe_prop, &build_prop),
        Some((RuntimeFilterOp::Gt, &p, &col("b", 1, DataType::Timestamp)))
    );

    // Mixed expression on one side is rejected.
    let pi = col("pi", 0, DataType::Number(NumberDataType::Int64));
    let bi = col("bi", 1, DataType::Number(NumberDataType::Int64));
    let sum: ScalarExpr = FunctionCall::new(None, "plus", vec![], vec![pi.clone(), bi])?.into();
    let mixed: ScalarExpr = FunctionCall::new(None, "gt", vec![], vec![sum, pi])?.into();
    assert!(extract_range_condition(&mixed, &probe_prop, &build_prop).is_none());
    Ok(())
}

#[test]
fn test_planner_pushes_timestamp_and_decimal_range_filters_through_projection_to_scan() -> Result<()>
{
    let dec = DataType::Decimal(DecimalSize::new_unchecked(18, 2));
    let fact_ts = col("ts", 0, DataType::Timestamp);
    let fact_amt = col("amt", 1, dec.clone());
    let proj_amt = col("amt_proj", 4, dec.clone());
    let ctrl_lo = col("lo", 2, DataType::Timestamp);
    let ctrl_min_amt = col("min_amt", 3, dec);

    let probe = SExpr::create_unary(
        Arc::new(
            EvalScalar {
                items: vec![ScalarItem {
                    scalar: fact_amt.clone(),
                    index: Symbol::new(4),
                }],
            }
            .into(),
        ),
        Arc::new(scan(0, &[0, 1])),
    );
    let build = scan(1, &[2, 3]);

    let c1: ScalarExpr =
        FunctionCall::new(None, "gte", vec![], vec![fact_ts.clone(), ctrl_lo])?.into();
    let c2: ScalarExpr =
        FunctionCall::new(None, "lt", vec![], vec![ctrl_min_amt, proj_amt])?.into();
    let join = Join {
        join_type: JoinType::Inner,
        non_equi_conditions: vec![c1, c2],
        ..Default::default()
    };

    let metadata = Metadata::default_ref();
    let planner = RuntimeFilterPlanner {
        metadata: &metadata,
        rules: vec![Box::new(RulePushDownFilterEvalScalar::new())],
    };
    let rewritten = planner.optimize_expr(SExpr::create_binary(
        Arc::new(join.into()),
        Arc::new(probe),
        Arc::new(build),
    ))?;

    let RelOperator::Join(out_join) = rewritten.plan() else {
        unreachable!()
    };
    let ops: Vec<_> = out_join.runtime_filters.iter().map(|rf| rf.op).collect();
    assert_eq!(ops, vec![RuntimeFilterOp::Gte, RuntimeFilterOp::Gt]);

    let mut cur = rewritten.child(0)?;
    while !matches!(cur.plan(), RelOperator::Scan(_)) {
        cur = cur.child(0)?;
    }
    let RelOperator::Scan(out_scan) = cur.plan() else {
        unreachable!()
    };
    let scan_keys: Vec<_> = out_scan
        .runtime_filters
        .iter()
        .map(|rf| rf.probe_key.clone())
        .collect();
    assert_eq!(scan_keys, vec![fact_ts, fact_amt]);
    Ok(())
}

#[test]
fn test_planner_skips_range_filters_on_left_mark_outer_multi_col_and_unsupported_types()
-> Result<()> {
    let i64_ty = DataType::Number(NumberDataType::Int64);
    let a = col("a", 0, i64_ty.clone());
    let b = col("b", 1, i64_ty.clone());
    let f_probe = col("fp", 2, DataType::Boolean);
    let lo = col("lo", 3, i64_ty);
    let f_build = col("fb", 4, DataType::Boolean);

    let probe = scan(0, &[0, 1, 2]);
    let build = scan(1, &[3, 4]);
    let metadata = Metadata::default_ref();
    let planner = RuntimeFilterPlanner {
        metadata: &metadata,
        rules: vec![],
    };

    // Multi-column probe `a + b >= lo`, unsupported Boolean `fp > fb` and nondeterministic
    // build bound `a < lo + rand()` must be skipped on Inner join.
    let sum: ScalarExpr = FunctionCall::new(None, "plus", vec![], vec![a.clone(), b])?.into();
    let multi_col: ScalarExpr =
        FunctionCall::new(None, "gte", vec![], vec![sum, lo.clone()])?.into();
    let bool_cmp: ScalarExpr =
        FunctionCall::new(None, "gt", vec![], vec![f_probe, f_build])?.into();
    let rand: ScalarExpr = FunctionCall::new(None, "rand", vec![], vec![])?.into();
    let random_bound: ScalarExpr =
        FunctionCall::new(None, "plus", vec![], vec![lo.clone(), rand])?.into();
    let nondeterministic: ScalarExpr =
        FunctionCall::new(None, "lt", vec![], vec![a.clone(), random_bound])?.into();
    let inner = Join {
        join_type: JoinType::Inner,
        non_equi_conditions: vec![multi_col, bool_cmp, nondeterministic],
        ..Default::default()
    };
    let out = planner.optimize_expr(SExpr::create_binary(
        Arc::new(inner.into()),
        Arc::new(probe.clone()),
        Arc::new(build.clone()),
    ))?;
    let RelOperator::Join(out_inner) = out.plan() else {
        unreachable!()
    };
    assert!(out_inner.runtime_filters.is_empty());

    // Valid single-column range predicate must still be skipped on LeftMark / Left / Full joins.
    let valid_range: ScalarExpr = FunctionCall::new(None, "gte", vec![], vec![a, lo])?.into();
    for unsupported_join in [JoinType::LeftMark, JoinType::Left, JoinType::Full] {
        let j = Join {
            join_type: unsupported_join,
            non_equi_conditions: vec![valid_range.clone()],
            ..Default::default()
        };
        let rewritten = planner.optimize_expr(SExpr::create_binary(
            Arc::new(j.into()),
            Arc::new(probe.clone()),
            Arc::new(build.clone()),
        ))?;
        let RelOperator::Join(out_join) = rewritten.plan() else {
            unreachable!()
        };
        assert!(out_join.runtime_filters.is_empty());
    }
    Ok(())
}
