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

use crate::ColumnSet;
use crate::IndexType;
use crate::optimizer::cost::row_width::build_weight;
use crate::optimizer::cost::row_width::merge_source_fits_build_budget;
use crate::optimizer::cost::row_width::summarize_s_expr;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::optimizer::ir::StatInfo;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::RelOp;
use crate::plans::RelOperator;

fn contains_recursive_cte(expr: &SExpr) -> bool {
    matches!(expr.plan(), RelOperator::RecursiveCteScan(_))
        || expr.children().any(contains_recursive_cte)
}

pub(super) fn contains_table_index(expr: &SExpr, table_index: IndexType) -> bool {
    matches!(expr.plan(), RelOperator::Scan(scan) if scan.table_index == table_index)
        || expr
            .children()
            .any(|child| contains_table_index(child, table_index))
}

pub(super) fn keep_merge_preserved_source_build(
    join: &Join,
    left_child: &SExpr,
    right_child: &SExpr,
    stat_context: &StatContext,
    parent_required: Option<&ColumnSet>,
    merge_target_table_index: Option<IndexType>,
    max_memory_usage: u64,
) -> Result<bool> {
    let Some(target_idx) = merge_target_table_index else {
        return Ok(false);
    };
    if !matches!(join.join_type, JoinType::Right | JoinType::RightAnti)
        || join.equi_conditions.is_empty()
        || !contains_table_index(left_child, target_idx)
    {
        return Ok(false);
    }
    let right_rel_expr = RelExpr::with_s_expr(right_child);
    let right_stat = right_rel_expr.derive_cardinality(stat_context)?;
    let right_prop = right_rel_expr.derive_relational_prop()?;
    let right_cols = if let Some(parent_req) = parent_required {
        let (_, mut rreq) = join.derive_children_required_columns(parent_req);
        rreq.retain(|c| right_prop.output_columns.contains(c));
        rreq
    } else {
        right_prop.output_columns.clone()
    };
    let right_sum = summarize_s_expr(right_child);
    Ok(merge_source_fits_build_budget(
        &right_stat,
        &right_cols,
        &right_sum,
        max_memory_usage,
    ))
}

fn should_commute(
    join_type: JoinType,
    left: &StatInfo,
    right: &StatInfo,
    left_weight: f64,
    right_weight: f64,
) -> bool {
    if left_weight < right_weight {
        return matches!(
            join_type,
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
                | JoinType::LeftMark
                | JoinType::RightMark
        );
    }

    if left_weight != right_weight {
        return false;
    }

    if left.cardinality == 0.0
        && right.cardinality == 0.0
        && matches!(join_type, JoinType::Left | JoinType::Right)
    {
        let left_proven_empty = left.statistics.precise_cardinality == Some(0);
        let right_proven_empty = right.statistics.precise_cardinality == Some(0);
        if left_proven_empty != right_proven_empty {
            // The right child is the hash build side. Prefer the input that is
            // proven empty over one whose zero cardinality is only estimated.
            return left_proven_empty;
        }
    }

    matches!(
        join_type,
        JoinType::Right | JoinType::RightSingle | JoinType::RightSemi | JoinType::RightAnti
    )
}

/// Rule to apply commutativity of join operator.
/// Since we will always use the right child as build side, this
/// rule will help us measure which child is the better one.
pub struct RuleCommuteJoin {
    id: RuleID,
    matchers: Vec<Matcher>,
    stat_context: StatContext,
    parent_required: Option<ColumnSet>,
    merge_target_table_index: Option<IndexType>,
    max_memory_usage: u64,
}

impl RuleCommuteJoin {
    pub fn new(stat_context: StatContext) -> Self {
        Self::new_with_context(stat_context, None, None, 0)
    }

    pub fn new_with_required_columns(
        stat_context: StatContext,
        parent_required: Option<ColumnSet>,
    ) -> Self {
        Self::new_with_context(stat_context, parent_required, None, 0)
    }

    pub fn new_with_context(
        stat_context: StatContext,
        parent_required: Option<ColumnSet>,
        merge_target_table_index: Option<IndexType>,
        max_memory_usage: u64,
    ) -> Self {
        Self {
            id: RuleID::CommuteJoin,
            stat_context,
            parent_required,
            merge_target_table_index,
            max_memory_usage,

            // LogicalJoin
            // | \
            // *  *
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Join,
                children: vec![Matcher::Leaf, Matcher::Leaf],
            }],
        }
    }
}

impl Rule for RuleCommuteJoin {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let RelOperator::Join(join) = s_expr.plan() else {
            return Ok(());
        };

        if join.build_side_cache_info.is_some() {
            return Ok(());
        }

        let left_child = s_expr.child(0)?;
        let right_child = s_expr.child(1)?;

        if join.join_type == JoinType::Cross
            && (contains_recursive_cte(left_child) || contains_recursive_cte(right_child))
        {
            return Ok(());
        }

        if keep_merge_preserved_source_build(
            join,
            left_child,
            right_child,
            &self.stat_context,
            self.parent_required.as_ref(),
            self.merge_target_table_index,
            self.max_memory_usage,
        )? {
            return Ok(());
        }
        let left_rel_expr = RelExpr::with_s_expr(left_child);
        let right_rel_expr = RelExpr::with_s_expr(right_child);
        let left_stat = left_rel_expr.derive_cardinality(&self.stat_context)?;
        let right_stat = right_rel_expr.derive_cardinality(&self.stat_context)?;
        let left_prop = left_rel_expr.derive_relational_prop()?;
        let right_prop = right_rel_expr.derive_relational_prop()?;
        let (left_cols, right_cols) = if let Some(parent_req) = &self.parent_required {
            let (mut lreq, mut rreq) = join.derive_children_required_columns(parent_req);
            lreq.retain(|c| left_prop.output_columns.contains(c));
            rreq.retain(|c| right_prop.output_columns.contains(c));
            (lreq, rreq)
        } else {
            (
                left_prop.output_columns.clone(),
                right_prop.output_columns.clone(),
            )
        };
        let left_sum = summarize_s_expr(left_child);
        let right_sum = summarize_s_expr(right_child);
        let left_weight = build_weight(&left_stat, &left_cols, &left_sum);
        let right_weight = build_weight(&right_stat, &right_cols, &right_sum);
        let need_commute = should_commute(
            join.join_type,
            &left_stat,
            &right_stat,
            left_weight,
            right_weight,
        );
        if need_commute {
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
            result.set_applied_rule(&self.id);
            state.add_result(result);
        }
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}
