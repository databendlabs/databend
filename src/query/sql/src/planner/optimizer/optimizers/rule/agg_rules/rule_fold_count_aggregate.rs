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
use databend_common_expression::QuerySpecificValues;
use databend_common_expression::Scalar;
use databend_common_expression::types::NumberScalar;
use databend_common_statistics::StatCount;
use databend_storages_common_table_meta::meta::sum_statistics_type;

use crate::binder::wrap_cast;
use crate::optimizer::ir::ColumnStatSet;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::AggregateFunction;
use crate::plans::ConstantExpr;
use crate::plans::DummyTableScan;
use crate::plans::EvalScalar;
use crate::plans::Operator;
use crate::plans::RelOp;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;
use crate::plans::Scan;

/// Fold simple `COUNT` and `SUM` aggregates with statistics information. `AVG`
/// is folded too, as the binder rewrites it to `SUM / COUNT`.
///
/// `COUNT` needs the exact row count and null counts of its input. `SUM` also
/// needs the exact sum of its column, which only a scan of every row of a table
/// has: see [`ScanColumnStatistics::sum`](crate::plans::ScanColumnStatistics).
pub struct RuleFoldCountAggregate {
    id: RuleID,
    matchers: Vec<Matcher>,
    stat_context: StatContext,
    query_specific_values: QuerySpecificValues,
}

impl RuleFoldCountAggregate {
    pub fn new(stat_context: StatContext, query_specific_values: QuerySpecificValues) -> Self {
        Self {
            id: RuleID::FoldCountAggregate,
            stat_context,
            query_specific_values,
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

impl Rule for RuleFoldCountAggregate {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let RelOperator::Aggregate(agg) = s_expr.plan() else {
            return Ok(());
        };
        if !agg.group_items.is_empty() {
            return Ok(());
        }
        let is_foldable = agg.aggregate_functions.iter().all(|agg| match &agg.scalar {
            ScalarExpr::AggregateFunction(agg_func) => {
                matches!(agg_func.func_name.as_str(), "count" | "sum") && !agg_func.distinct
            }
            _ => false,
        });
        // Deriving the input statistics walks the whole input subtree, so only do it for
        // aggregates that can be folded.
        if !is_foldable {
            return Ok(());
        }

        let rel_expr = RelExpr::with_s_expr(s_expr);
        let input_stat_info = rel_expr.derive_cardinality_child(0, &self.stat_context)?;
        let Some(table_card) = input_stat_info.statistics.precise_cardinality else {
            return Ok(());
        };
        let column_stats = &input_stat_info.statistics.column_stats;
        let full_scan = full_table_scan(s_expr.child(0)?, table_card);

        let mut scalars = Vec::with_capacity(agg.aggregate_functions.len());
        for item in agg.aggregate_functions.iter() {
            let ScalarExpr::AggregateFunction(agg_func) = &item.scalar else {
                return Ok(());
            };
            let folded = match agg_func.func_name.as_str() {
                "count" => fold_count(agg_func, column_stats, table_card),
                _ => full_scan.and_then(|scan| fold_sum(agg_func, scan, column_stats, table_card)),
            };
            let Some(folded) = folded else {
                return Ok(());
            };
            scalars.push(ScalarItem {
                index: item.index,
                scalar: folded,
            });
        }
        if reads_non_deterministic(s_expr.child(0)?) {
            // The count is computed from statistics derived with e.g. `now()`, which the
            // estimate does not record.
            self.query_specific_values.record();
        }
        let eval_scalar = EvalScalar { items: scalars };
        // Collect source table indexes from the original plan for cache invalidation
        let source_table_indexes = DummyTableScan::collect_source_tables(s_expr);
        let dummy_table_scan = DummyTableScan::with_source_tables(source_table_indexes);
        state.add_result(SExpr::create_unary(
            Arc::new(eval_scalar.into()),
            Arc::new(SExpr::create_leaf(Arc::new(dummy_table_scan.into()))),
        ));
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

fn fold_count(
    agg_func: &AggregateFunction,
    column_stats: &ColumnStatSet,
    table_card: u64,
) -> Option<ScalarExpr> {
    let card = match agg_func.args.as_slice() {
        [] => table_card,
        [ScalarExpr::BoundColumnRef(col)] => {
            let StatCount::Exact(null_count) = column_stats.get(&col.column.index)?.null_count()
            else {
                return None;
            };
            table_card.checked_sub(null_count)?
        }
        _ => return None,
    };
    Some(ScalarExpr::ConstantExpr(ConstantExpr {
        span: agg_func.span,
        value: Scalar::Number(NumberScalar::UInt64(card)),
    }))
}

/// The scan in `s_expr` if it reads all the `table_card` rows of its table, so
/// that the sums of its column statistics are the sums of the rows it reads.
/// The scan may be below an EvalScalar, which keeps the rows.
fn full_table_scan(s_expr: &SExpr, table_card: u64) -> Option<&Scan> {
    let scan = match s_expr.plan() {
        RelOperator::Scan(scan) => scan,
        RelOperator::EvalScalar(_) => match s_expr.child(0).ok()?.plan() {
            RelOperator::Scan(scan) => scan,
            _ => return None,
        },
        _ => return None,
    };
    let reads_all_rows = scan
        .push_down_predicates
        .as_ref()
        .is_none_or(|predicates| predicates.is_empty())
        && scan.secure_predicates.is_none()
        && scan.prewhere.is_none()
        && scan.limit.is_none()
        && scan.sample.is_none()
        && scan.change_type.is_none()
        && scan.runtime_filters.is_empty()
        && scan.inverted_index.is_none()
        && scan.vector_index.is_none()
        && scan
            .statistics
            .table_stats
            .as_ref()
            .and_then(|stats| stats.num_rows)
            == Some(table_card);
    reads_all_rows.then_some(scan)
}

/// Folds `SUM` of a column of `scan` to the sum in its statistics, or `None` if
/// the sum is unknown, e.g. it overflows the result type.
fn fold_sum(
    agg_func: &AggregateFunction,
    scan: &Scan,
    column_stats: &ColumnStatSet,
    table_card: u64,
) -> Option<ScalarExpr> {
    if !agg_func.params.is_empty() || !agg_func.sort_descs.is_empty() {
        return None;
    }
    let [ScalarExpr::BoundColumnRef(col)] = agg_func.args.as_slice() else {
        return None;
    };
    let index = col.column.index;
    if !scan.columns.contains(&index) {
        return None;
    }
    let sum = scan
        .statistics
        .column_stats
        .get(&index)?
        .as_ref()?
        .sum
        .as_ref()?;
    let StatCount::Exact(null_count) = column_stats.get(&index)?.null_count() else {
        return None;
    };
    let count = table_card.checked_sub(null_count)?;

    // The constant must have exactly the type SUM returns, only without Nullable:
    // the cast below adds Nullable, and would convert a sum of another type, e.g.
    // one kept before the type of the column changed.
    let return_type = agg_func.return_type.as_ref();
    let sum_type = return_type.remove_nullable();
    if sum_statistics_type(&col.column.data_type)? != sum_type
        || sum.as_ref().infer_data_type() != sum_type
    {
        return None;
    }
    // SUM returns NULL without a non-NULL value.
    let value = if count == 0 {
        Scalar::Null
    } else {
        sum.clone()
    };
    let constant = ScalarExpr::ConstantExpr(ConstantExpr {
        span: agg_func.span,
        value,
    });
    Some(wrap_cast(&constant, return_type))
}

fn reads_non_deterministic(s_expr: &SExpr) -> bool {
    s_expr
        .plan()
        .scalar_expr_iter()
        .any(|scalar| !scalar.is_deterministic())
        || s_expr.children().any(reads_non_deterministic)
}
