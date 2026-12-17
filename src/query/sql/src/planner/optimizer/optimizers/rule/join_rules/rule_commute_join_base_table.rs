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

use super::rule_commute_join::keep_merge_preserved_source_build;
use crate::ColumnSet;
use crate::IndexType;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::Operator;
use crate::plans::RelOp;
use crate::plans::RelOperator;

fn contains_recursive_cte(expr: &SExpr) -> bool {
    matches!(expr.plan(), RelOperator::RecursiveCteScan(_))
        || expr.children().any(contains_recursive_cte)
}

/// Rule to apply commutativity of join operator.
/// In opposite to RuleCommuteJoin, this rule only applies to base tables.
pub struct RuleCommuteJoinBaseTable {
    id: RuleID,
    matchers: Vec<Matcher>,
    stat_context: Option<StatContext>,
    parent_required: Option<ColumnSet>,
    merge_target_table_index: Option<IndexType>,
    max_memory_usage: u64,
}

impl RuleCommuteJoinBaseTable {
    pub fn new() -> Self {
        Self {
            id: RuleID::CommuteJoinBaseTable,
            stat_context: None,
            parent_required: None,
            merge_target_table_index: None,
            max_memory_usage: 0,

            // LogicalJoin
            // | \
            // *  *
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Join,
                children: vec![Matcher::Leaf, Matcher::Leaf],
            }],
        }
    }

    pub fn new_with_context(
        stat_context: StatContext,
        parent_required: Option<ColumnSet>,
        merge_target_table_index: Option<IndexType>,
        max_memory_usage: u64,
    ) -> Self {
        Self {
            stat_context: Some(stat_context),
            parent_required,
            merge_target_table_index,
            max_memory_usage,
            ..Self::new()
        }
    }

    fn should_skip_merge_commute(
        &self,
        join: &Join,
        left_child: &SExpr,
        right_child: &SExpr,
    ) -> Result<bool> {
        let Some(stat_context) = &self.stat_context else {
            return Ok(false);
        };
        keep_merge_preserved_source_build(
            join,
            left_child,
            right_child,
            stat_context,
            self.parent_required.as_ref(),
            self.merge_target_table_index,
            self.max_memory_usage,
        )
    }
}

impl Rule for RuleCommuteJoinBaseTable {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let RelOperator::Join(join) = s_expr.plan() else {
            return Ok(());
        };
        let left_child = s_expr.child(0)?;
        let right_child = s_expr.child(1)?;

        if join.join_type == JoinType::Cross
            && (contains_recursive_cte(left_child) || contains_recursive_cte(right_child))
        {
            return Ok(());
        }

        // Skip if the children are not base tables.
        if left_child.plan.rel_op() == RelOp::Join || right_child.plan.rel_op() == RelOp::Join {
            return Ok(());
        }

        if self.should_skip_merge_commute(join, left_child, right_child)? {
            return Ok(());
        }

        match join.join_type {
            JoinType::Inner
            | JoinType::Cross
            | JoinType::Left
            | JoinType::Right
            | JoinType::LeftSingle
            | JoinType::RightSingle
            | JoinType::LeftSemi
            | JoinType::RightSemi
            | JoinType::LeftAnti
            | JoinType::RightAnti
            | JoinType::LeftMark => {
                let mut join = join.clone();
                // Swap the join conditions side
                for condition in join.equi_conditions.iter_mut() {
                    std::mem::swap(&mut condition.left, &mut condition.right);
                }
                join.join_type = join.join_type.opposite();
                // Runtime filters are built from the old build side.
                join.runtime_filters.clear();
                join.single_to_inner = join.single_to_inner.map(|join_type| join_type.opposite());
                let mut result = SExpr::create_binary(
                    Arc::new(join.into()),
                    s_expr.right_child_arc(),
                    s_expr.left_child_arc(),
                );

                // Disable the following rules for the generated expression
                result.set_applied_rule(&RuleID::CommuteJoinBaseTable);
                result.set_applied_rule(&RuleID::LeftExchangeJoin);

                state.add_result(result);
            }
            _ => {}
        }

        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
    fn transformation(&self) -> bool {
        false
    }
}

impl Default for RuleCommuteJoinBaseTable {
    fn default() -> Self {
        Self::new()
    }
}
