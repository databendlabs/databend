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
/// projections over a single-row `DummyTableScan` (for example, uncorrelated `MIN`/`MAX` or
/// `COUNT(*)` scalar subqueries folded after decorrelation).
///
/// Replacing the join with `EvalScalar(constants)` (and `Filter(conditions)` for inner/cross
/// semantics) lets existing filter push-down rules substitute literal bounds directly into table
/// scans while removing the runtime cross/single join.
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

    fn try_eliminate_side(
        &self,
        join: &Join,
        constant_side: &SExpr,
        surviving_side: &SExpr,
        apply_conditions: bool,
        wrap_nullable: bool,
    ) -> Result<Option<SExpr>> {
        let Some((items, source_table_indexes)) =
            extract_constant_dummy_row(constant_side, &self.func_ctx, wrap_nullable)?
        else {
            return Ok(None);
        };

        let mut predicates = Vec::new();
        if apply_conditions {
            for condition in &join.equi_conditions {
                if condition.is_null_equal {
                    return Ok(None);
                }
                predicates.push(
                    FunctionCall::new(
                        None,
                        "eq",
                        vec![],
                        vec![condition.left.clone(), condition.right.clone()],
                    )?
                    .into(),
                );
            }
            predicates.extend(join.non_equi_conditions.iter().cloned());
        }

        if !source_table_indexes.is_empty() {
            self.metadata
                .write()
                .add_folded_source_tables(&source_table_indexes);
        }

        let mut plan = surviving_side.clone();
        if !items.is_empty() {
            plan = SExpr::create_unary(Arc::new(EvalScalar { items }.into()), Arc::new(plan));
        }
        if !predicates.is_empty() {
            plan = SExpr::create_unary(Arc::new(Filter { predicates }.into()), Arc::new(plan));
        }
        Ok(Some(plan))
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

        let left = s_expr.child(0)?;
        let right = s_expr.child(1)?;
        let has_conditions =
            !join.equi_conditions.is_empty() || !join.non_equi_conditions.is_empty();

        // Candidate tuples: (eliminate_right, apply_conditions, wrap_nullable).
        // `DummyTableScan` always yields exactly one row, so `single_to_inner` cardinality checks
        // are statically satisfied; preserve nullability for columns originating on an outer join's
        // null-supplying side so downstream column bindings remain consistent.
        let candidates: &[(bool, bool, bool)] = match join.join_type {
            JoinType::Cross | JoinType::Inner => &[(true, true, false), (false, true, false)],
            JoinType::Left | JoinType::LeftSingle if join.single_to_inner.is_some() => {
                &[(true, true, true)]
            }
            JoinType::Left | JoinType::LeftSingle if !has_conditions => &[(true, false, true)],
            JoinType::Right | JoinType::RightSingle if join.single_to_inner.is_some() => {
                &[(false, true, true)]
            }
            JoinType::Right | JoinType::RightSingle if !has_conditions => &[(false, false, true)],
            _ => return Ok(()),
        };

        for &(eliminate_right, apply_conditions, wrap_nullable) in candidates {
            let (constant_side, surviving_side) = if eliminate_right {
                (right, left)
            } else {
                (left, right)
            };
            if let Some(rewritten) = self.try_eliminate_side(
                &join,
                constant_side,
                surviving_side,
                apply_conditions,
                wrap_nullable,
            )? {
                state.add_result(rewritten);
                return Ok(());
            }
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
            let original_type = item.scalar.data_type();
            let Some((value, folded_type)) = expr.constant_value(func_ctx) else {
                return Ok(None);
            };
            if folded_type.remove_nullable() != original_type.remove_nullable() {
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
