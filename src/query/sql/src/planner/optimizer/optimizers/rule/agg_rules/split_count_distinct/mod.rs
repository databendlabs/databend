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

//! Unified optimizer rewrite splitting single-key, composite-key, and multi-key `COUNT(DISTINCT)`
//! aggregations (alongside decomposable companions `COUNT`, `SUM0`, `SUM`, `MIN`, `MAX`, and
//! binder-lowered `AVG`) into distributed, spillable two-stage `GROUP BY` plans.

mod classify;
mod multi_set;
mod single_set;

use databend_common_exception::Result;

use self::classify::classify_aggregate_plan;
use self::multi_set::build_multi_set_plan;
use self::single_set::build_single_set_plan;
use crate::MetadataRef;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::RelOp;
use crate::plans::RelOperator;

/// At most one group per this many input rows (scaled by the number of distinct key sets) for
/// grouped aggregates to split.
const MIN_ROWS_PER_GROUP: f64 = 100.0;

pub struct RuleSplitGroupedCountDistinct {
    id: RuleID,
    matchers: Vec<Matcher>,
    stat_context: StatContext,
    metadata: MetadataRef,
}

impl RuleSplitGroupedCountDistinct {
    pub fn new(stat_context: StatContext, metadata: MetadataRef) -> Self {
        Self {
            id: RuleID::SplitGroupedCountDistinct,
            stat_context,
            metadata,
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Aggregate,
                children: vec![Matcher::Leaf],
            }],
        }
    }
}

impl Rule for RuleSplitGroupedCountDistinct {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let RelOperator::Aggregate(agg) = s_expr.plan() else {
            return Ok(());
        };
        let Some(classified) = classify_aggregate_plan(agg) else {
            return Ok(());
        };

        let num_sets = classified.distinct_sets.len();
        let rel_expr = RelExpr::with_s_expr(s_expr);
        let input_stat = rel_expr.derive_cardinality_child(0, &self.stat_context)?;
        let rows = input_stat.cardinality;
        if agg.group_items.is_empty() {
            if input_stat
                .statistics
                .precise_cardinality
                .is_some_and(|n| (n as f64) < MIN_ROWS_PER_GROUP)
                || (rows > 0.0 && rows < MIN_ROWS_PER_GROUP)
            {
                return Ok(());
            }
        } else {
            // Without key NDVs the estimate is a third of the rows, never few enough.
            let groups = rel_expr.derive_cardinality(&self.stat_context)?.cardinality;
            if groups.is_nan() || groups * MIN_ROWS_PER_GROUP * (num_sets as f64) > rows {
                return Ok(());
            }
        }

        let child = s_expr.unary_child_arc();
        let rewritten = if num_sets == 1 {
            Some(build_single_set_plan(
                agg,
                classified,
                child,
                &self.metadata,
            )?)
        } else {
            build_multi_set_plan(agg, classified, child, &self.metadata)?
        };
        if let Some(plan) = rewritten {
            state.add_result(plan);
        }
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_catalog::TableStatistics;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Metadata;
    use crate::Symbol;
    use crate::Visibility;
    use crate::plans::Aggregate;
    use crate::plans::AggregateFunction;
    use crate::plans::BoundColumnRef;
    use crate::plans::DummyTableScan;
    use crate::plans::ScalarExpr;
    use crate::plans::ScalarItem;
    use crate::plans::Scan;
    use crate::plans::Statistics;

    fn col(idx: usize, ty: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                format!("c{idx}"),
                Symbol::new(idx),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        })
    }

    fn agg_fn(
        out: usize,
        name: &str,
        distinct: bool,
        args: Vec<ScalarExpr>,
        ret: DataType,
    ) -> ScalarItem {
        ScalarItem {
            scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                span: None,
                func_name: name.to_string(),
                distinct,
                params: vec![],
                args,
                return_type: Box::new(ret),
                display_name: name.to_string(),
                sort_descs: vec![],
            }),
            index: Symbol::new(out),
        }
    }

    fn run(
        group_items: Vec<ScalarItem>,
        aggs: Vec<ScalarItem>,
        child: SExpr,
    ) -> Result<(Option<SExpr>, MetadataRef)> {
        let metadata = Metadata::default_ref();
        let rule = RuleSplitGroupedCountDistinct::new(
            StatContext::without_settings(Default::default()),
            metadata.clone(),
        );
        let agg = Aggregate {
            group_items,
            aggregate_functions: aggs,
            ..Default::default()
        };
        let mut state = TransformResult::new();
        rule.apply(
            &SExpr::create_unary(Arc::new(agg.into()), Arc::new(child)),
            &mut state,
        )?;
        Ok((state.results().first().cloned(), metadata))
    }

    fn scan(num_rows: Option<u64>) -> SExpr {
        SExpr::create_leaf(Scan {
            table_index: 0,
            columns: [0, 1, 2, 3].into_iter().map(Symbol::new).collect(),
            statistics: Arc::new(Statistics {
                table_stats: Some(TableStatistics {
                    num_rows,
                    number_of_blocks: Some(1),
                    number_of_segments: Some(1),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    #[test]
    fn test_split_global_composite_multi_distinct_and_companions() -> Result<()> {
        let u64_ty = DataType::Number(NumberDataType::UInt64);
        let i64_ty = DataType::Number(NumberDataType::Int64);
        let ni64_ty = i64_ty.clone().wrap_nullable();
        let x = col(1, ni64_ty.clone());
        let y = col(2, ni64_ty.clone());
        let z = col(3, i64_ty.clone());

        // 1. Global count_distinct + count + sum0 + sum + min + max all split into two phases.
        let (out, md) = run(
            vec![],
            vec![
                agg_fn(4, "count", false, vec![], u64_ty.clone()),
                agg_fn(5, "count_distinct", false, vec![x.clone()], u64_ty.clone()),
                agg_fn(6, "sum0", false, vec![y.clone()], u64_ty.clone()),
                agg_fn(7, "sum", false, vec![y.clone()], ni64_ty.clone()),
                agg_fn(8, "min", false, vec![y.clone()], ni64_ty.clone()),
                agg_fn(9, "max", false, vec![y.clone()], ni64_ty.clone()),
            ],
            scan(Some(10_000)),
        )?;
        let out = out.expect("expected split");
        let outer: Aggregate = out.plan().clone().try_into()?;
        let inner: Aggregate = out.child(0)?.plan().clone().try_into()?;
        assert!(
            outer.group_items.is_empty()
                && inner.group_items.len() == 1
                && inner.aggregate_functions.len() == 5
        );
        let names: Vec<_> = outer
            .aggregate_functions
            .iter()
            .map(|it| match &it.scalar {
                ScalarExpr::AggregateFunction(f) => f.func_name.as_str(),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(names, vec!["sum0", "count", "sum0", "sum", "min", "max"]);
        assert_eq!(md.read().columns().len(), 5);

        // 2. Composite nullable `count_distinct(x, y)` splits via intermediate validity EvalScalar.
        let (comp_out, _) = run(
            vec![],
            vec![agg_fn(
                4,
                "count_distinct",
                false,
                vec![x.clone(), y.clone()],
                u64_ty.clone(),
            )],
            scan(Some(10_000)),
        )?;
        let comp_out = comp_out.expect("expected composite nullable split");
        let comp_outer: Aggregate = comp_out.plan().clone().try_into()?;
        assert_eq!(comp_outer.group_items.len(), 0);
        assert!(matches!(
            comp_out.child(0)?.plan(),
            RelOperator::EvalScalar(_)
        ));
        let comp_inner: Aggregate = comp_out.child(0)?.child(0)?.plan().clone().try_into()?;
        assert_eq!(comp_inner.group_items.len(), 2);

        // 3. Composite with at most one nullable arg (`count_distinct(x, z)`) needs no EvalScalar.
        let (comp1_out, _) = run(
            vec![],
            vec![agg_fn(
                4,
                "count_distinct",
                false,
                vec![x.clone(), z.clone()],
                u64_ty.clone(),
            )],
            scan(Some(10_000)),
        )?;
        let comp1_out = comp1_out.expect("expected composite 1-nullable split");
        assert!(matches!(
            comp1_out.child(0)?.plan(),
            RelOperator::Aggregate(_)
        ));

        // 4. Multi-column `count_distinct(x), count_distinct(y)` + `sum(z)` splits via GroupingSets.
        let (multi_out, _) = run(
            vec![],
            vec![
                agg_fn(4, "count_distinct", false, vec![x.clone()], u64_ty.clone()),
                agg_fn(5, "count_distinct", false, vec![y.clone()], u64_ty.clone()),
                agg_fn(6, "sum", false, vec![z], ni64_ty),
            ],
            scan(Some(10_000)),
        )?;
        let multi_out = multi_out.expect("expected multi-distinct GroupingSets split");
        let multi_inner: Aggregate = multi_out.child(0)?.child(0)?.plan().clone().try_into()?;
        assert!(multi_inner.from_distinct);
        assert_eq!(multi_inner.grouping_sets.as_ref().unwrap().sets.len(), 2);

        // 5. Skipped: small table (< 100), DummyTableScan, group-key overlap, unsupported agg, Bitmap, Null.
        let cd_x = vec![agg_fn(
            4,
            "count_distinct",
            false,
            vec![x.clone()],
            u64_ty.clone(),
        )];
        assert!(run(vec![], cd_x.clone(), scan(Some(50)))?.0.is_none());
        assert!(
            run(
                vec![],
                cd_x.clone(),
                SExpr::create_leaf(DummyTableScan::new())
            )?
            .0
            .is_none()
        );
        assert!(
            run(
                vec![ScalarItem {
                    scalar: x.clone(),
                    index: Symbol::new(1)
                }],
                cd_x,
                scan(Some(10_000))
            )?
            .0
            .is_none()
        );
        for bad_aggs in [
            vec![
                agg_fn(4, "count_distinct", false, vec![x], u64_ty.clone()),
                agg_fn(
                    5,
                    "stddev_pop",
                    false,
                    vec![y],
                    DataType::Number(NumberDataType::Float64),
                ),
            ],
            vec![agg_fn(
                4,
                "count_distinct",
                false,
                vec![col(1, DataType::Bitmap)],
                u64_ty.clone(),
            )],
            vec![agg_fn(
                4,
                "count_distinct",
                false,
                vec![col(1, DataType::Null)],
                u64_ty,
            )],
        ] {
            let (res, md) = run(vec![], bad_aggs, scan(Some(10_000)))?;
            assert!(res.is_none() && md.read().columns().is_empty());
        }
        Ok(())
    }
}
