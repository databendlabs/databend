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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::Result;

use crate::ColumnBinding;
use crate::Visibility;
use crate::optimizer::Optimizer;
use crate::optimizer::ir::ExprVisitor;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::VisitAction;
use crate::plans::Aggregate;
use crate::plans::BoundColumnRef;
use crate::plans::ConstantExpr;
use crate::plans::EvalScalar;
use crate::plans::FunctionCall;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

pub struct RuleNormalizeAggregateOptimizer {}

impl RuleNormalizeAggregateOptimizer {
    pub fn new() -> Self {
        RuleNormalizeAggregateOptimizer {}
    }

    pub fn optimize_sync(&mut self, s_expr: SExpr) -> Result<SExpr> {
        Ok(s_expr.accept(self)?.unwrap_or(s_expr))
    }

    /// Returns `None` if the aggregate is already normalized.
    fn normalize_aggregate(&self, aggregate: &Aggregate, s_expr: &SExpr) -> Result<Option<SExpr>> {
        if let Some(rewritten) = self.rewrite_distinct_count(aggregate, s_expr)? {
            return Ok(Some(rewritten));
        }
        let mut work_expr = None;
        let mut alias_functions_index = vec![];
        let mut new_aggregate_functions = Vec::with_capacity(aggregate.aggregate_functions.len());
        let mut post_aggregate_scalars = Vec::new();

        let mut rewritten = false;

        for aggregate_function in &aggregate.aggregate_functions {
            if let ScalarExpr::AggregateFunction(function) = &aggregate_function.scalar {
                if !function.distinct
                    && function.func_name == "count"
                    && (function.args.is_empty()
                        || !function.args[0].data_type().is_nullable_or_null())
                {
                    // A single `count()` is already normalized.
                    rewritten |= !function.args.is_empty() || work_expr.is_some();
                    if work_expr.is_none() {
                        let mut new_function = function.clone();
                        new_function.args = vec![];

                        work_expr = Some((aggregate_function.index, function.clone()));
                        new_aggregate_functions.push(ScalarItem {
                            index: aggregate_function.index,
                            scalar: ScalarExpr::AggregateFunction(new_function),
                        });
                    }

                    alias_functions_index.push((aggregate_function.index, function.clone()));
                    continue;
                }

                // rewrite count(distinct item)/uniq/count_distinct on grouping key to 1 (or 0 if null)
                let distinct_on_group_key = ((function.distinct && function.func_name == "count")
                    || function.func_name == "uniq"
                    || function.func_name == "count_distinct")
                    && function.args.len() == 1
                    && aggregate.grouping_sets.is_none()
                    && function.args.iter().all(|expr| {
                        if let ScalarExpr::BoundColumnRef(r) = expr {
                            aggregate
                                .group_items
                                .iter()
                                .any(|item| item.index == r.column.index)
                        } else {
                            false
                        }
                    })
                    && function
                        .args
                        .iter()
                        .all(|expr| !expr.data_type().is_nullable_or_null());

                if distinct_on_group_key {
                    rewritten = true;

                    // Grouping sets rewrite will wrap grouping keys into nullable and inject NULLs
                    // for sets where the key is absent, so treat them as nullable even if the
                    // original column type is non-nullable.
                    let mut nullable = function.args[0].data_type().is_nullable_or_null();
                    if !nullable {
                        if let Some(grouping_sets) = &aggregate.grouping_sets {
                            if !grouping_sets.sets.is_empty() {
                                nullable = true;
                            }
                        }
                    }

                    let scalar = if nullable {
                        let not_null_check = ScalarExpr::FunctionCall(FunctionCall::new(
                            None,
                            "is_not_null".to_string(),
                            vec![],
                            vec![function.args[0].clone()],
                        )?);

                        ScalarExpr::FunctionCall(FunctionCall::new(
                            None,
                            "if".to_string(),
                            vec![],
                            vec![
                                not_null_check,
                                ScalarExpr::ConstantExpr(ConstantExpr {
                                    span: None,
                                    value: 1u64.into(),
                                }),
                                ScalarExpr::ConstantExpr(ConstantExpr {
                                    span: None,
                                    value: 0u64.into(),
                                }),
                            ],
                        )?)
                    } else {
                        ScalarExpr::ConstantExpr(ConstantExpr {
                            span: None,
                            value: 1u64.into(),
                        })
                    };

                    post_aggregate_scalars.push(ScalarItem {
                        index: aggregate_function.index,
                        scalar,
                    });

                    continue;
                }
            }

            new_aggregate_functions.push(aggregate_function.clone());
        }

        // Recreate literal keys above the aggregate with their original symbols.
        // Keep all-constant groups intact: removing the last key would produce
        // a global aggregate, which returns a row even on empty input.
        let is_constant = |item: &ScalarItem| matches!(item.scalar, ScalarExpr::ConstantExpr(_));
        let move_constant_keys = aggregate.grouping_sets.is_none()
            && aggregate.rank_limit.is_none()
            && aggregate.group_items.len() > 1
            && aggregate.group_items.iter().any(is_constant)
            && !aggregate.group_items.iter().all(is_constant);

        if !rewritten && !move_constant_keys {
            return Ok(None);
        }

        let mut group_items = aggregate.group_items.clone();
        if move_constant_keys {
            post_aggregate_scalars.extend(group_items.extract_if(.., |item| is_constant(item)));
        }

        let new_aggregate = Aggregate {
            adaptive_topk_count: None,
            group_items,
            aggregate_functions: new_aggregate_functions,
            from_distinct: aggregate.from_distinct,
            rank_limit: aggregate.rank_limit.clone(),
            grouping_sets: aggregate.grouping_sets.clone(),
        };

        let mut new_aggregate = SExpr::create_unary(new_aggregate, s_expr.unary_child_arc());

        let mut scalar_items = Vec::new();

        if let Some((work_index, work_c)) = work_expr {
            if alias_functions_index.len() >= 2 {
                for (alias_function_index, _alias_function) in alias_functions_index {
                    scalar_items.push(ScalarItem {
                        index: alias_function_index,
                        scalar: ScalarExpr::BoundColumnRef(BoundColumnRef {
                            span: None,
                            column: ColumnBinding {
                                table_name: None,
                                table_index: None,
                                database_name: None,
                                column_position: None,
                                index: work_index,
                                virtual_expr: None,
                                data_type: work_c.return_type.clone(),
                                visibility: Visibility::Visible,
                                column_name: work_c.display_name.clone(),
                                is_srf: false,
                                column_name_lower: None,
                            },
                        }),
                    })
                }
            }
        }

        scalar_items.extend(post_aggregate_scalars);

        if !scalar_items.is_empty() {
            new_aggregate = SExpr::create_unary(
                Arc::new(
                    EvalScalar {
                        items: scalar_items,
                    }
                    .into(),
                ),
                Arc::new(new_aggregate),
            );
        }

        Ok(Some(new_aggregate))
    }

    // Rewrite `count(distinct a, b, ..)` to `count(*)` over an inner `GROUP BY`
    // that deduplicates the distinct arguments.
    fn rewrite_distinct_count(
        &self,
        aggregate: &Aggregate,
        s_expr: &SExpr,
    ) -> Result<Option<SExpr>> {
        if aggregate.grouping_sets.is_some()
            || aggregate.aggregate_functions.len() != 1
            || s_expr.arity() != 1
            || !aggregate.group_items.is_empty()
        {
            return Ok(None);
        }

        let agg_item = &aggregate.aggregate_functions[0];
        let ScalarExpr::AggregateFunction(function) = &agg_item.scalar else {
            return Ok(None);
        };

        let is_distinct_count = (function.func_name == "count" && function.distinct)
            || function.func_name == "count_distinct";
        if !is_distinct_count || function.args.len() <= 1 {
            return Ok(None);
        }

        // Skip rewrite when any argument is nullable or Null, to preserve NULL-skipping semantics.
        if function
            .args
            .iter()
            .any(|expr| expr.data_type().is_nullable_or_null())
        {
            return Ok(None);
        }

        let mut new_group_items = aggregate.group_items.clone();
        let mut seen = HashSet::with_capacity(new_group_items.len() + function.args.len());
        for item in &new_group_items {
            seen.insert(item.index);
        }

        for arg in &function.args {
            let ScalarExpr::BoundColumnRef(column) = arg else {
                return Ok(None);
            };
            if seen.insert(column.column.index) {
                new_group_items.push(ScalarItem {
                    index: column.column.index,
                    scalar: arg.clone(),
                });
            }
        }

        let inner_aggregate = Aggregate {
            adaptive_topk_count: None,
            group_items: new_group_items,
            aggregate_functions: vec![],
            from_distinct: aggregate.from_distinct,
            rank_limit: None,
            grouping_sets: None,
        };

        let mut new_function = function.clone();
        new_function.func_name = "count".to_string();
        new_function.distinct = false;
        new_function.args = vec![];
        new_function.sort_descs = vec![];

        let outer_aggregate = Aggregate {
            adaptive_topk_count: None,
            group_items: aggregate.group_items.clone(),
            aggregate_functions: vec![ScalarItem {
                index: agg_item.index,
                scalar: ScalarExpr::AggregateFunction(new_function),
            }],
            from_distinct: aggregate.from_distinct,
            rank_limit: aggregate.rank_limit.clone(),
            grouping_sets: aggregate.grouping_sets.clone(),
        };

        Ok(Some(SExpr::create_unary(
            Arc::new(outer_aggregate.into()),
            Arc::new(SExpr::create_unary(
                Arc::new(inner_aggregate.into()),
                s_expr.unary_child_arc(),
            )),
        )))
    }
}

impl ExprVisitor for RuleNormalizeAggregateOptimizer {
    fn visit(&mut self, _: &SExpr) -> Result<VisitAction> {
        Ok(VisitAction::Continue)
    }

    fn post_visit(&mut self, s_expr: &SExpr) -> Result<VisitAction> {
        if let RelOperator::Aggregate(aggregate) = s_expr.plan()
            && let Some(rewritten) = self.normalize_aggregate(aggregate, s_expr)?
        {
            return Ok(VisitAction::Replace(rewritten));
        }
        Ok(VisitAction::Continue)
    }
}

impl Default for RuleNormalizeAggregateOptimizer {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl Optimizer for RuleNormalizeAggregateOptimizer {
    fn name(&self) -> String {
        "RuleNormalizeAggregateOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.optimize_sync(s_expr)
    }
}
