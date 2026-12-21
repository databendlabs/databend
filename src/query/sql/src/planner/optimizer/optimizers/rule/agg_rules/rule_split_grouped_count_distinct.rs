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

use crate::ColumnBindingBuilder;
use crate::MetadataRef;
use crate::Visibility;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Aggregate;
use crate::plans::AggregateFunction;
use crate::plans::BoundColumnRef;
use crate::plans::RelOp;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

/// At most one group per this many input rows for the rewrite.
const MIN_ROWS_PER_GROUP: f64 = 100.0;

/// Deduplicate before counting distinct values globally or in few groups:
///
/// ```text
/// Aggregate: GROUP BY g; count(DISTINCT x), count(*)
/// ```
///
/// becomes
///
/// ```text
/// Aggregate: GROUP BY g; count(x), sum0(cnt)
/// └── Aggregate: GROUP BY g, x; cnt = count(*)
/// ```
///
/// A group keeps a set of its distinct values, and with zero or few groups the sets are large,
/// unspillable for ungrouped single-state aggregation, and leave one or a few final aggregates
/// with most of the work. The inner aggregate hash-partitions `(g, x)` across all workers and can
/// spill. `count(x)` skips the pair of a NULL `x`, as `count(DISTINCT x)` skips NULL, and `sum0`
/// emits non-nullable `0` on empty ungrouped input to preserve `count` semantics.
///
/// Applies when all distinct calls target the same column `x` (not `Bitmap` or `Null`), every
/// companion aggregate is decomposable (`count`, `sum0`, `min`, `max`), the group keys are
/// columns, and for grouped aggregates statistics expect at most one group per
/// `MIN_ROWS_PER_GROUP` input rows (for ungrouped aggregates, skip only when input cardinality is
/// known to be below `MIN_ROWS_PER_GROUP`).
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
            //  Aggregate
            //  \
            //   *
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Aggregate,
                children: vec![Matcher::Leaf],
            }],
        }
    }
}

enum SplitAggregateKind<'a> {
    CountDistinct(&'a AggregateFunction, &'a BoundColumnRef),
    Companion {
        func: &'a AggregateFunction,
        outer_func_name: &'static str,
    },
}

fn classify_aggregate(item: &ScalarItem) -> Option<SplitAggregateKind<'_>> {
    let ScalarExpr::AggregateFunction(func) = &item.scalar else {
        return None;
    };
    if !func.params.is_empty() || !func.sort_descs.is_empty() {
        return None;
    }
    let is_count_distinct = (func.func_name.eq_ignore_ascii_case("count") && func.distinct)
        || func.func_name.eq_ignore_ascii_case("count_distinct");
    if is_count_distinct {
        let [ScalarExpr::BoundColumnRef(arg)] = func.args.as_slice() else {
            return None;
        };
        if matches!(
            arg.column.data_type.remove_nullable(),
            DataType::Bitmap | DataType::Null
        ) {
            return None;
        }
        return Some(SplitAggregateKind::CountDistinct(func, arg));
    }
    if func.distinct || matches!(func.return_type.as_ref(), DataType::Null) {
        return None;
    }
    let outer_func_name = if func.func_name.eq_ignore_ascii_case("count") && func.args.len() <= 1 {
        "sum0"
    } else if let [arg] = func.args.as_slice()
        && !matches!(arg.data_type().as_ref(), DataType::Null)
    {
        if func.func_name.eq_ignore_ascii_case("sum0") {
            "sum0"
        } else if func.func_name.eq_ignore_ascii_case("min") {
            "min"
        } else if func.func_name.eq_ignore_ascii_case("max") {
            "max"
        } else {
            return None;
        }
    } else {
        return None;
    };
    Some(SplitAggregateKind::Companion {
        func,
        outer_func_name,
    })
}

impl Rule for RuleSplitGroupedCountDistinct {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let RelOperator::Aggregate(agg) = s_expr.plan() else {
            return Ok(());
        };
        if agg.grouping_sets.is_some() || agg.rank_limit.is_some() {
            return Ok(());
        }

        let mut distinct_arg: Option<&BoundColumnRef> = None;
        let mut classified = Vec::with_capacity(agg.aggregate_functions.len());
        for item in &agg.aggregate_functions {
            let Some(kind) = classify_aggregate(item) else {
                return Ok(());
            };
            if let SplitAggregateKind::CountDistinct(_, arg) = &kind {
                match distinct_arg {
                    None => distinct_arg = Some(arg),
                    Some(prev) if prev.column.index == arg.column.index => {}
                    Some(_) => return Ok(()),
                }
            }
            classified.push((item, kind));
        }
        let Some(arg) = distinct_arg else {
            return Ok(());
        };

        let group_columns = agg.group_items.iter().all(|group| {
            matches!(&group.scalar, ScalarExpr::BoundColumnRef(c) if c.column.index == group.index)
        });
        if !group_columns || agg.group_items.iter().any(|g| g.index == arg.column.index) {
            return Ok(());
        }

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
            // Without the NDVs of the keys the estimate is a third of the rows, never few enough.
            let groups = rel_expr.derive_cardinality(&self.stat_context)?.cardinality;
            if groups.is_nan() || groups * MIN_ROWS_PER_GROUP > rows {
                return Ok(());
            }
        }

        let mut group_items = agg.group_items.clone();
        group_items.push(ScalarItem {
            scalar: ScalarExpr::BoundColumnRef(arg.clone()),
            index: arg.column.index,
        });

        let mut inner_aggs = Vec::new();
        let mut outer_aggs = Vec::with_capacity(classified.len());
        for (item, kind) in classified {
            match kind {
                SplitAggregateKind::CountDistinct(func, col) => {
                    outer_aggs.push(ScalarItem {
                        scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                            func_name: "count".to_string(),
                            distinct: false,
                            params: vec![],
                            sort_descs: vec![],
                            display_name: format!("count({})", col.column.column_name),
                            ..func.clone()
                        }),
                        index: item.index,
                    });
                }
                SplitAggregateKind::Companion {
                    func,
                    outer_func_name,
                } => {
                    let inner_type = func.return_type.as_ref().clone();
                    let inner_alias = format!("__split_distinct_{}_{}", func.func_name, item.index);
                    let inner_index = self
                        .metadata
                        .write()
                        .add_derived_column(inner_alias.clone(), inner_type.clone());
                    inner_aggs.push(ScalarItem {
                        scalar: item.scalar.clone(),
                        index: inner_index,
                    });
                    let inner_ref = ScalarExpr::BoundColumnRef(BoundColumnRef {
                        span: None,
                        column: ColumnBindingBuilder::new(
                            inner_alias.clone(),
                            inner_index,
                            Box::new(inner_type),
                            Visibility::Visible,
                        )
                        .build(),
                    });
                    outer_aggs.push(ScalarItem {
                        scalar: ScalarExpr::AggregateFunction(AggregateFunction {
                            func_name: outer_func_name.to_string(),
                            args: vec![inner_ref],
                            display_name: format!("{outer_func_name}({inner_alias})"),
                            ..func.clone()
                        }),
                        index: item.index,
                    });
                }
            }
        }

        let pairs = Aggregate {
            group_items,
            aggregate_functions: inner_aggs,
            ..Default::default()
        };
        let count = Aggregate {
            group_items: agg.group_items.clone(),
            aggregate_functions: outer_aggs,
            from_distinct: agg.from_distinct,
            rank_limit: agg.rank_limit.clone(),
            grouping_sets: agg.grouping_sets.clone(),
            adaptive_topk_count: agg.adaptive_topk_count,
        };
        state.add_result(SExpr::create_unary(
            Arc::new(count.into()),
            Arc::new(SExpr::create_unary(
                Arc::new(pairs.into()),
                s_expr.unary_child_arc(),
            )),
        ));
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::TableStatistics;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::Metadata;
    use crate::Symbol;
    use crate::plans::DummyTableScan;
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
            columns: [0, 1, 2].into_iter().map(Symbol::new).collect(),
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
    fn test_split_global_count_distinct_and_guards() -> Result<()> {
        let u64_ty = DataType::Number(NumberDataType::UInt64);
        let i64_ty = DataType::Number(NumberDataType::Int64);
        let ni64_ty = i64_ty.clone().wrap_nullable();
        let x = col(1, ni64_ty.clone());
        let y = col(2, ni64_ty.clone());

        // Global count_distinct + decomposable companions split into two phases.
        let (out, md) = run(
            vec![],
            vec![
                agg_fn(3, "count", false, vec![], u64_ty.clone()),
                agg_fn(4, "count_distinct", false, vec![x.clone()], u64_ty.clone()),
                agg_fn(5, "sum0", false, vec![y.clone()], i64_ty),
                agg_fn(6, "min", false, vec![y.clone()], ni64_ty.clone()),
                agg_fn(7, "max", false, vec![y.clone()], ni64_ty),
            ],
            scan(Some(10_000)),
        )?;
        let out = out.expect("expected split");
        let outer: Aggregate = out.plan().clone().try_into()?;
        let inner: Aggregate = out.child(0)?.plan().clone().try_into()?;
        assert!(
            outer.group_items.is_empty()
                && inner.group_items.len() == 1
                && inner.aggregate_functions.len() == 4
        );
        let names: Vec<_> = outer
            .aggregate_functions
            .iter()
            .map(|it| match &it.scalar {
                ScalarExpr::AggregateFunction(f) => f.func_name.as_str(),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(names, vec!["sum0", "count", "sum0", "min", "max"]);
        assert_eq!(md.read().columns().len(), 4);

        // Missing stats and multiple distinct calls on the same column also split.
        assert!(
            run(
                vec![],
                vec![agg_fn(3, "count", true, vec![x.clone()], u64_ty.clone())],
                scan(None)
            )?
            .0
            .is_some()
        );
        let out = run(
            vec![],
            vec![
                agg_fn(3, "count", true, vec![x.clone()], u64_ty.clone()),
                agg_fn(4, "count_distinct", false, vec![x.clone()], u64_ty.clone()),
            ],
            scan(Some(10_000)),
        )?
        .0
        .unwrap();
        let inner: Aggregate = out.child(0)?.plan().clone().try_into()?;
        assert!(inner.aggregate_functions.is_empty());

        // Skipped: below threshold (stats or DummyTableScan), two distinct cols, avg, Bitmap/Null, group-key overlap.
        let cd_x = vec![agg_fn(
            3,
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
                agg_fn(3, "count_distinct", false, vec![x.clone()], u64_ty.clone()),
                agg_fn(4, "count_distinct", false, vec![y.clone()], u64_ty.clone()),
            ],
            vec![
                agg_fn(3, "count_distinct", false, vec![x], u64_ty.clone()),
                agg_fn(
                    4,
                    "avg",
                    false,
                    vec![y],
                    DataType::Number(NumberDataType::Float64),
                ),
            ],
            vec![agg_fn(
                3,
                "count_distinct",
                false,
                vec![col(1, DataType::Bitmap)],
                u64_ty.clone(),
            )],
            vec![agg_fn(
                3,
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
