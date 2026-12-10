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
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::FunctionContext;

use crate::IndexType;
use crate::MetadataRef;
use crate::Symbol;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::ConstantExpr;
use crate::plans::EvalScalar;
use crate::plans::Filter;
use crate::plans::FunctionCall;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::RelOp;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

/// Eliminate a join whose input on one side is a chain of deterministic constant `EvalScalar`
/// projections over a single-row `DummyTableScan`.
pub struct RuleEliminateConstantJoin {
    id: RuleID,
    matchers: Vec<Matcher>,
    metadata: MetadataRef,
    func_ctx: FunctionContext,
}

impl RuleEliminateConstantJoin {
    pub fn new(metadata: MetadataRef, func_ctx: FunctionContext) -> Self {
        Self {
            id: RuleID::EliminateConstantJoin,
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Join,
                children: vec![Matcher::Leaf, Matcher::Leaf],
            }],
            metadata,
            func_ctx,
        }
    }
}

impl Rule for RuleEliminateConstantJoin {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let join: Join = s_expr.plan().clone().try_into()?;
        if join.is_lateral
            || join.build_side_cache_info.is_some()
            || join.spatial_join.is_some()
            || !join.runtime_filters.is_empty()
        {
            return Ok(());
        }

        let has_conds = !join.equi_conditions.is_empty() || !join.non_equi_conditions.is_empty();
        let (allow_left, allow_right, apply_conds, wrap_nullable) = match join.join_type {
            JoinType::Cross | JoinType::Inner => (true, true, true, false),
            JoinType::Left | JoinType::LeftSingle if join.single_to_inner.is_some() => {
                (false, true, true, true)
            }
            JoinType::Left | JoinType::LeftSingle if !has_conds => (false, true, false, true),
            JoinType::Right | JoinType::RightSingle if join.single_to_inner.is_some() => {
                (true, false, true, true)
            }
            JoinType::Right | JoinType::RightSingle if !has_conds => (true, false, false, true),
            _ => return Ok(()),
        };
        if apply_conds && join.has_null_equi_condition() {
            return Ok(());
        }

        let (left, right) = (s_expr.child(0)?, s_expr.child(1)?);
        for (enabled, constant_side, surviving_side) in
            [(allow_right, right, left), (allow_left, left, right)]
        {
            if !enabled {
                continue;
            }
            let Some((items, source_tables)) =
                extract_constant_dummy_row(constant_side, &self.func_ctx, wrap_nullable)?
            else {
                continue;
            };
            if !source_tables.is_empty() {
                self.metadata
                    .write()
                    .add_folded_source_tables(&source_tables);
            }

            let mut plan = surviving_side.clone();
            if !items.is_empty() {
                plan = SExpr::create_unary(Arc::new(EvalScalar { items }.into()), Arc::new(plan));
            }
            if apply_conds && has_conds {
                let mut predicates =
                    Vec::with_capacity(join.equi_conditions.len() + join.non_equi_conditions.len());
                for cond in &join.equi_conditions {
                    predicates.push(
                        FunctionCall::new(None, "eq", vec![], vec![
                            cond.left.clone(),
                            cond.right.clone(),
                        ])?
                        .into(),
                    );
                }
                predicates.extend(join.non_equi_conditions.iter().cloned());
                plan = SExpr::create_unary(Arc::new(Filter { predicates }.into()), Arc::new(plan));
            }
            state.add_result(plan);
            return Ok(());
        }
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

fn extract_constant_dummy_row(
    side: &SExpr,
    func_ctx: &FunctionContext,
    wrap_nullable: bool,
) -> Result<Option<(Vec<ScalarItem>, Vec<IndexType>)>> {
    let mut layers = Vec::new();
    let mut current = side;
    while let RelOperator::EvalScalar(eval) = current.plan() {
        layers.push(eval);
        current = current.child(0)?;
    }
    let RelOperator::DummyTableScan(dummy) = current.plan() else {
        return Ok(None);
    };

    let mut env: HashMap<Symbol, ScalarExpr> = HashMap::new();
    let mut items: Vec<ScalarItem> = Vec::new();
    for eval in layers.into_iter().rev() {
        let mut next_env = env.clone();
        for item in &eval.items {
            let mut expr = item.scalar.clone();
            for (&symbol, constant) in &env {
                expr.replace_column_with_scalar(symbol, constant)?;
            }
            if !expr.used_columns().is_empty()
                || expr.has_subquery()
                || expr.depends_on_other_rows()
                || !expr.is_deterministic()
            {
                return Ok(None);
            }
            let Some((value, folded_type)) = expr.constant_value(func_ctx) else {
                return Ok(None);
            };
            if folded_type.remove_nullable() != item.scalar.data_type().remove_nullable() {
                return Ok(None);
            }
            let target_type = if wrap_nullable {
                folded_type.wrap_nullable()
            } else {
                folded_type
            };
            let folded = ScalarExpr::TypedConstantExpr(
                ConstantExpr {
                    span: item.scalar.span(),
                    value,
                },
                target_type,
            );
            next_env.insert(item.index, folded.clone());
            if let Some(existing) = items.iter_mut().find(|entry| entry.index == item.index) {
                existing.scalar = folded;
            } else {
                items.push(ScalarItem {
                    scalar: folded,
                    index: item.index,
                });
            }
        }
        env = next_env;
    }

    Ok(Some((items, dummy.source_table_indexes.clone())))
}

#[cfg(test)]
#[path = "rule_eliminate_constant_join_tests.rs"]
mod tests;
