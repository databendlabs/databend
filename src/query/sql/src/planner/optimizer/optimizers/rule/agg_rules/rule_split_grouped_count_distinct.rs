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
    let name = func.func_name.to_ascii_lowercase();
    let outer_func_name = match (name.as_str(), func.args.as_slice()) {
        ("count", [] | [_]) => "sum0",
        ("sum0", [arg]) if !matches!(arg.data_type().as_ref(), DataType::Null) => "sum0",
        ("min", [arg]) if !matches!(arg.data_type().as_ref(), DataType::Null) => "min",
        ("max", [arg]) if !matches!(arg.data_type().as_ref(), DataType::Null) => "max",
        _ => return None,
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
        let agg: Aggregate = s_expr.plan().clone().try_into()?;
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
            ..agg
        };
        state.add_result(SExpr::create_unary(
            Arc::new(count.into()),
            Arc::new(SExpr::create_unary(
                Arc::new(pairs.into()),
                Arc::new(s_expr.child(0)?.clone()),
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
    use std::sync::Arc;

    use databend_common_catalog::TableStatistics;
    use databend_common_exception::Result;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::Metadata;
    use crate::Symbol;
    use crate::plans::DummyTableScan;
    use crate::plans::Scan;
    use crate::plans::Statistics;

    fn int64_col(name: &str, idx: usize, nullable: bool) -> BoundColumnRef {
        let ty = if nullable {
            DataType::Number(NumberDataType::Int64).wrap_nullable()
        } else {
            DataType::Number(NumberDataType::Int64)
        };
        BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                name.to_string(),
                Symbol::new(idx),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        }
    }

    fn agg_item(
        out_idx: usize,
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
            index: Symbol::new(out_idx),
        }
    }

    fn uint64() -> DataType {
        DataType::Number(NumberDataType::UInt64)
    }

    fn nullable_int64() -> DataType {
        DataType::Number(NumberDataType::Int64).wrap_nullable()
    }

    fn scan_child(num_rows: Option<u64>) -> (StatContext, SExpr) {
        let scan = Scan {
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
        };
        (
            StatContext::without_settings(Default::default()),
            SExpr::create_leaf(scan),
        )
    }

    #[test]
    fn test_splits_global_count_distinct_with_decomposable_companions() -> Result<()> {
        let (stat_ctx, scan) = scan_child(Some(10_000));
        let metadata = Metadata::default_ref();
        for i in 0..8 {
            metadata
                .write()
                .add_derived_column(format!("c{i}"), uint64());
        }
        let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
        let y = ScalarExpr::BoundColumnRef(int64_col("y", 2, true));
        let agg = Aggregate {
            group_items: vec![],
            aggregate_functions: vec![
                agg_item(3, "count", false, vec![], uint64()),
                agg_item(4, "count_distinct", false, vec![x], uint64()),
                agg_item(
                    5,
                    "sum0",
                    false,
                    vec![y.clone()],
                    DataType::Number(NumberDataType::Int64),
                ),
                agg_item(6, "min", false, vec![y.clone()], nullable_int64()),
                agg_item(7, "max", false, vec![y], nullable_int64()),
            ],
            ..Default::default()
        };

        let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, metadata.clone());
        let mut state = TransformResult::new();
        rule.apply(
            &SExpr::create_unary(Arc::new(agg.into()), Arc::new(scan)),
            &mut state,
        )?;
        let rewritten = state.results().first().expect("expected split");

        let outer: Aggregate = rewritten.plan().clone().try_into()?;
        let inner: Aggregate = rewritten.child(0)?.plan().clone().try_into()?;
        assert!(outer.group_items.is_empty());
        assert_eq!(inner.group_items.len(), 1);
        assert_eq!(inner.aggregate_functions.len(), 4);

        let outer_names: Vec<_> = outer
            .aggregate_functions
            .iter()
            .map(|it| match &it.scalar {
                ScalarExpr::AggregateFunction(f) => f.func_name.as_str(),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(outer_names, vec!["sum0", "count", "sum0", "min", "max"]);
        assert_eq!(metadata.read().columns().len(), 12);
        Ok(())
    }

    #[test]
    fn test_splits_global_when_table_stats_missing() -> Result<()> {
        let (stat_ctx, scan) = scan_child(None);
        let metadata = Metadata::default_ref();
        let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
        let agg = Aggregate {
            group_items: vec![],
            aggregate_functions: vec![agg_item(3, "count", true, vec![x], uint64())],
            ..Default::default()
        };

        let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, metadata);
        let mut state = TransformResult::new();
        rule.apply(
            &SExpr::create_unary(Arc::new(agg.into()), Arc::new(scan)),
            &mut state,
        )?;
        assert_eq!(state.results().len(), 1);
        Ok(())
    }

    #[test]
    fn test_skips_global_when_input_cardinality_known_below_threshold() -> Result<()> {
        let (stat_ctx, small_scan) = scan_child(Some(50));
        let metadata = Metadata::default_ref();
        let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
        let agg = Aggregate {
            group_items: vec![],
            aggregate_functions: vec![agg_item(3, "count_distinct", false, vec![x], uint64())],
            ..Default::default()
        };

        let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, metadata);
        let mut state = TransformResult::new();
        rule.apply(
            &SExpr::create_unary(Arc::new(agg.clone().into()), Arc::new(small_scan)),
            &mut state,
        )?;
        assert!(state.results().is_empty());

        // DummyTableScan has precise_cardinality == Some(1) < 100 -> also skipped.
        rule.apply(
            &SExpr::create_unary(
                Arc::new(agg.into()),
                Arc::new(SExpr::create_leaf(DummyTableScan::new())),
            ),
            &mut state,
        )?;
        assert!(state.results().is_empty());
        Ok(())
    }

    #[test]
    fn test_deduplicates_multiple_count_distinct_on_same_column() -> Result<()> {
        let (stat_ctx, scan) = scan_child(Some(10_000));
        let metadata = Metadata::default_ref();
        let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
        let agg = Aggregate {
            group_items: vec![],
            aggregate_functions: vec![
                agg_item(3, "count", true, vec![x.clone()], uint64()),
                agg_item(4, "count_distinct", false, vec![x], uint64()),
            ],
            ..Default::default()
        };

        let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, metadata);
        let mut state = TransformResult::new();
        rule.apply(
            &SExpr::create_unary(Arc::new(agg.into()), Arc::new(scan)),
            &mut state,
        )?;
        let rewritten = state.results().first().expect("expected split");
        let inner: Aggregate = rewritten.child(0)?.plan().clone().try_into()?;
        let outer: Aggregate = rewritten.plan().clone().try_into()?;
        assert!(inner.aggregate_functions.is_empty());
        assert_eq!(outer.aggregate_functions.len(), 2);
        Ok(())
    }

    #[test]
    fn test_skips_two_distinct_columns_or_non_decomposable_companion() -> Result<()> {
        let (stat_ctx, scan) = scan_child(Some(10_000));
        let metadata = Metadata::default_ref();
        let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
        let y = ScalarExpr::BoundColumnRef(int64_col("y", 2, true));
        let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, metadata.clone());

        let two_distinct = Aggregate {
            group_items: vec![],
            aggregate_functions: vec![
                agg_item(3, "count_distinct", false, vec![x.clone()], uint64()),
                agg_item(4, "count_distinct", false, vec![y.clone()], uint64()),
            ],
            ..Default::default()
        };
        let mut state = TransformResult::new();
        rule.apply(
            &SExpr::create_unary(Arc::new(two_distinct.into()), Arc::new(scan.clone())),
            &mut state,
        )?;
        assert!(state.results().is_empty());

        let with_avg = Aggregate {
            group_items: vec![],
            aggregate_functions: vec![
                agg_item(3, "count_distinct", false, vec![x], uint64()),
                agg_item(
                    4,
                    "avg",
                    false,
                    vec![y],
                    DataType::Number(NumberDataType::Float64),
                ),
            ],
            ..Default::default()
        };
        rule.apply(
            &SExpr::create_unary(Arc::new(with_avg.into()), Arc::new(scan)),
            &mut state,
        )?;
        assert!(state.results().is_empty());
        assert!(metadata.read().columns().is_empty());
        Ok(())
    }

    #[test]
    fn test_skips_bitmap_null_and_group_key_overlap() -> Result<()> {
        let (stat_ctx, scan) = scan_child(Some(10_000));
        let rule = RuleSplitGroupedCountDistinct::new(stat_ctx, Metadata::default_ref());

        for bad_type in [DataType::Bitmap, DataType::Null] {
            let bad_col = ScalarExpr::BoundColumnRef(BoundColumnRef {
                span: None,
                column: ColumnBindingBuilder::new(
                    "b".to_string(),
                    Symbol::new(1),
                    Box::new(bad_type),
                    Visibility::Visible,
                )
                .build(),
            });
            let agg = Aggregate {
                group_items: vec![],
                aggregate_functions: vec![agg_item(
                    3,
                    "count_distinct",
                    false,
                    vec![bad_col],
                    uint64(),
                )],
                ..Default::default()
            };
            let mut state = TransformResult::new();
            rule.apply(
                &SExpr::create_unary(Arc::new(agg.into()), Arc::new(scan.clone())),
                &mut state,
            )?;
            assert!(state.results().is_empty());
        }

        let x = ScalarExpr::BoundColumnRef(int64_col("x", 1, true));
        let overlap = Aggregate {
            group_items: vec![ScalarItem {
                scalar: x.clone(),
                index: Symbol::new(1),
            }],
            aggregate_functions: vec![agg_item(3, "count_distinct", false, vec![x], uint64())],
            ..Default::default()
        };
        let mut state = TransformResult::new();
        rule.apply(
            &SExpr::create_unary(Arc::new(overlap.into()), Arc::new(scan)),
            &mut state,
        )?;
        assert!(state.results().is_empty());
        Ok(())
    }
}
