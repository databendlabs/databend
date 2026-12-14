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

use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Aggregate;
use crate::plans::ConstantExpr;
use crate::plans::DummyTableScan;
use crate::plans::EvalScalar;
use crate::plans::Operator;
use crate::plans::RelOp;
use crate::plans::ScalarExpr;

/// Fold simple `COUNT(*)` aggregate with statistics information.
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
        let agg: Aggregate = s_expr.plan().clone().try_into()?;

        let is_simple_count = agg.group_items.is_empty()
            && agg.aggregate_functions.iter().all(|agg| match &agg.scalar {
                ScalarExpr::AggregateFunction(agg_func) => {
                    agg_func.func_name == "count" && !agg_func.distinct
                }
                _ => false,
            });
        // Deriving the input statistics walks the whole input subtree, so only do it for
        // aggregates that can be folded.
        if !is_simple_count {
            return Ok(());
        }

        let rel_expr = RelExpr::with_s_expr(s_expr);
        let input_stat_info = rel_expr.derive_cardinality_child(0, &self.stat_context)?;

        let column_stats = &input_stat_info.statistics.column_stats;
        if let Some(table_card) = &input_stat_info.statistics.precise_cardinality {
            let mut scalars = agg.aggregate_functions;
            for item in scalars.iter_mut() {
                let ScalarExpr::AggregateFunction(agg_func) = item.scalar.clone() else {
                    return Ok(());
                };
                if agg_func.args.is_empty() {
                    item.scalar = ScalarExpr::ConstantExpr(ConstantExpr {
                        span: item.scalar.span(),
                        value: Scalar::Number(NumberScalar::UInt64(*table_card)),
                    });
                } else if let ScalarExpr::BoundColumnRef(col) = &agg_func.args[0]
                    && let Some(card) = column_stats.get(&col.column.index)
                    && let StatCount::Exact(null_count) = card.null_count()
                    && let Some(card) = table_card.checked_sub(null_count)
                {
                    item.scalar = ScalarExpr::ConstantExpr(ConstantExpr {
                        span: item.scalar.span(),
                        value: Scalar::Number(NumberScalar::UInt64(card)),
                    });
                } else {
                    return Ok(());
                }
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
        }
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

fn reads_non_deterministic(s_expr: &SExpr) -> bool {
    s_expr
        .plan()
        .scalar_expr_iter()
        .any(|scalar| !scalar.is_deterministic())
        || s_expr.children().any(reads_non_deterministic)
}
