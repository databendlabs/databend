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
use databend_common_expression::FunctionContext;

use crate::ColumnSet;
use crate::MetadataRef;
use crate::binder::JoinPredicate;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::operator::EquivalentConstantsVisitor;
use crate::optimizer::optimizers::operator::InferFilterOptimizer;
use crate::optimizer::optimizers::operator::JoinProperty;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::optimizer::optimizers::rule::can_filter_null;
use crate::optimizer::optimizers::rule::constant::false_constant;
use crate::optimizer::optimizers::rule::constant::is_falsy;
use crate::optimizer::optimizers::rule::convert_mark_to_semi_join;
use crate::optimizer::optimizers::rule::outer_join_to_anti_join;
use crate::optimizer::optimizers::rule::outer_join_to_inner_join;
use crate::optimizer::optimizers::rule::rewrite_predicates;
use crate::plans::ComparisonOp;
use crate::plans::Filter;
use crate::plans::FunctionCall;
use crate::plans::Join;
use crate::plans::JoinEquiCondition;
use crate::plans::JoinType;
use crate::plans::Operator;
use crate::plans::RelOp;
use crate::plans::ScalarExpr;
use crate::plans::VisitorMut;
use crate::plans::as_runtime_filter_predicate;

pub struct RulePushDownFilterJoin {
    matchers: Vec<Matcher>,
    metadata: MetadataRef,
    func_ctx: FunctionContext,
}

impl RulePushDownFilterJoin {
    pub fn new(metadata: MetadataRef, func_ctx: FunctionContext) -> Self {
        Self {
            // Filter
            //  \
            //   Join
            //   | \
            //   |  *
            //   *
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Filter,
                children: vec![Matcher::MatchOp {
                    op_type: RelOp::Join,
                    children: vec![Matcher::Leaf, Matcher::Leaf],
                }],
            }],
            metadata,
            func_ctx,
        }
    }
}

impl Rule for RulePushDownFilterJoin {
    fn id(&self) -> RuleID {
        RuleID::PushDownFilterJoin
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        // First, try to convert the outer join exclusion pattern to an anti join.
        if let Some(mut result) = outer_join_to_anti_join(s_expr, self.metadata.clone())? {
            result.set_applied_rule(&self.id());
            state.add_result(result);
            return Ok(());
        }

        // Second, try to convert outer join to inner join
        let (s_expr, outer_to_inner) =
            outer_join_to_inner_join(s_expr, self.metadata.clone(), &self.func_ctx)?;

        // Third, check if can convert mark join to semi join
        let (s_expr, mark_to_semi) = convert_mark_to_semi_join(&s_expr, self.metadata.clone())?;
        if s_expr.plan().rel_op() != RelOp::Filter {
            state.add_result(s_expr);
            return Ok(());
        }
        let filter: Filter = s_expr.plan().clone().try_into()?;
        if filter.predicates.is_empty() {
            state.add_result(s_expr);
            return Ok(());
        }

        // Finally, push down filter to join.
        let (need_push, mut result) =
            try_push_down_filter_join(&s_expr, self.metadata.clone(), &self.func_ctx)?;
        if !need_push && !outer_to_inner && !mark_to_semi {
            return Ok(());
        }

        result.set_applied_rule(&self.id());
        state.add_result(result);

        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

/// A runtime filter predicate only removes rows whose probe key cannot match the build side
/// of the join that created it, and that join rejects NULL keys. If the key is NULL for every
/// row that this outer join extends with NULLs, filtering the null-supplying input first
/// cannot change the rows that reach the originating join with a matchable key.
fn can_push_runtime_filter_into_null_supplying_side(
    predicate: &ScalarExpr,
    null_supplying_columns: &ColumnSet,
    join_type: &JoinType,
    metadata: MetadataRef,
    func_ctx: &FunctionContext,
) -> Result<bool> {
    // Single joins report an error for multiple matches; removing matches could hide it.
    if !matches!(join_type, JoinType::Left | JoinType::Right | JoinType::Full) {
        return Ok(false);
    }
    let Some((_, probe_key)) = as_runtime_filter_predicate(predicate) else {
        return Ok(false);
    };
    let key_is_not_null = ScalarExpr::FunctionCall(FunctionCall::new(
        None,
        "is_not_null".to_string(),
        vec![],
        vec![probe_key.clone()],
    )?);
    can_filter_null(
        &key_is_not_null,
        null_supplying_columns,
        join_type,
        metadata,
        func_ctx,
    )
}

fn try_push_down_filter_join(
    s_expr: &SExpr,
    metadata: MetadataRef,
    func_ctx: &FunctionContext,
) -> Result<(bool, SExpr)> {
    // Extract or predicates from Filter to push down them to join.
    // For example: `select * from t1, t2 where (t1.a=1 and t2.b=2) or (t1.a=2 and t2.b=1)`
    // The predicate will be rewritten to `((t1.a=1 and t2.b=2) or (t1.a=2 and t2.b=1)) and (t1.a=1 or t1.a=2) and (t2.b=2 or t2.b=1)`
    // So `(t1.a=1 or t1.a=1), (t2.b=2 or t2.b=1)` may be pushed down join and reduce rows between join
    let mut predicates = rewrite_predicates(s_expr)?;
    let join_expr = s_expr.child(0)?;
    let mut join: Join = join_expr.plan().clone().try_into()?;
    // A predicate moved into an input would also filter the rows that the join conditions see.
    if join.depends_on_other_rows() {
        return Ok((false, s_expr.clone()));
    }

    let rel_expr = RelExpr::with_s_expr(join_expr);
    let left_prop = rel_expr.derive_relational_prop_child(0)?;
    let right_prop = rel_expr.derive_relational_prop_child(1)?;
    let mut visitor = EquivalentConstantsVisitor::default();

    for predicate in predicates.iter_mut() {
        if let JoinPredicate::Both {
            is_equal_op: true, ..
        } = JoinPredicate::new(predicate, &left_prop, &right_prop)
        {
            // skip join eq conditions
            visitor.visit(&mut predicate.clone())?;
        } else {
            visitor.visit(predicate)?;
        }
    }
    // A join converted from a single join still reports an error when the single side has
    // several matches for a row. A filter on that side could remove matches and hide the
    // error, so it stays above the join. Predicates inferred through the join equalities
    // below remain safe: they cannot remove a match of any row that the filter keeps.
    let (single_side_is_left, single_side_is_right) = match join.single_to_inner {
        Some(JoinType::LeftSingle) => (false, true),
        Some(JoinType::RightSingle) => (true, false),
        _ => (false, false),
    };
    // A predicate that may reveal rows hidden by a view is only moved into an input whose
    // rows all reach the join output, or into the conditions of a join without conditions,
    // which already evaluates it on every pair. Below an inner join or into its conditions,
    // it would also see the rows that the join removes.
    let left_is_preserved = matches!(
        join.join_type,
        JoinType::Left
            | JoinType::LeftAny
            | JoinType::LeftSingle
            | JoinType::LeftAsof
            | JoinType::Full
            | JoinType::FullAsof
    );
    let right_is_preserved = matches!(
        join.join_type,
        JoinType::Right
            | JoinType::RightAny
            | JoinType::RightSingle
            | JoinType::RightAsof
            | JoinType::Full
            | JoinType::FullAsof
    );
    let join_has_no_conditions = matches!(join.join_type, JoinType::Cross | JoinType::Inner)
        && join.equi_conditions.is_empty()
        && join.non_equi_conditions.is_empty();
    let may_reveal_view_hidden_rows = {
        let metadata = metadata.read();
        predicates
            .iter()
            .map(|predicate| predicate.may_reveal_view_hidden_rows(&metadata))
            .collect::<Vec<_>>()
    };
    let original_predicates_count = predicates.len();
    let mut original_predicates = vec![];
    let mut left_push_down = vec![];
    let mut right_push_down = vec![];
    // Predicates that may reveal rows hidden by a view are not used to infer others.
    let mut left_view_guarded_push_down = vec![];
    let mut right_view_guarded_push_down = vec![];
    let mut push_down_predicates = vec![];
    let mut non_equi_predicates = vec![];
    for (predicate, may_reveal_view_hidden_rows) in
        predicates.into_iter().zip(may_reveal_view_hidden_rows)
    {
        if is_falsy(&predicate) {
            push_down_predicates = vec![false_constant()];
            break;
        }
        let pred = JoinPredicate::new(&predicate, &left_prop, &right_prop);
        match pred {
            JoinPredicate::ALL(_) => {
                push_down_predicates.push(predicate);
            }
            JoinPredicate::Left(_) if may_reveal_view_hidden_rows && !left_is_preserved => {
                original_predicates.push(predicate)
            }
            JoinPredicate::Right(_) if may_reveal_view_hidden_rows && !right_is_preserved => {
                original_predicates.push(predicate)
            }
            JoinPredicate::Both { .. }
                if may_reveal_view_hidden_rows && !join_has_no_conditions =>
            {
                original_predicates.push(predicate)
            }
            JoinPredicate::Left(_) if single_side_is_left => original_predicates.push(predicate),
            JoinPredicate::Right(_) if single_side_is_right => original_predicates.push(predicate),
            // An ANY outer join is never converted to an inner join. Filtering its
            // null-supplying input could turn a matched row into a NULL-extended row that the
            // predicate accepts, such as `coalesce(r.v, 0) = 0`.
            JoinPredicate::Left(_) if join.join_type == JoinType::RightAny => {
                original_predicates.push(predicate)
            }
            JoinPredicate::Right(_) if join.join_type == JoinType::LeftAny => {
                original_predicates.push(predicate)
            }
            JoinPredicate::Left(_) => {
                if matches!(
                    join.join_type,
                    JoinType::Right | JoinType::RightSingle | JoinType::Full | JoinType::FullAsof
                ) {
                    if can_filter_null(
                        &predicate,
                        &left_prop.output_columns,
                        &join.join_type,
                        metadata.clone(),
                        func_ctx,
                    )? || can_push_runtime_filter_into_null_supplying_side(
                        &predicate,
                        &left_prop.output_columns,
                        &join.join_type,
                        metadata.clone(),
                        func_ctx,
                    )? {
                        if may_reveal_view_hidden_rows {
                            left_view_guarded_push_down.push(predicate);
                        } else {
                            left_push_down.push(predicate);
                        }
                    } else {
                        original_predicates.push(predicate);
                    }
                } else {
                    if may_reveal_view_hidden_rows {
                        left_view_guarded_push_down.push(predicate);
                    } else {
                        left_push_down.push(predicate);
                    }
                }
            }
            JoinPredicate::Right(_) => {
                if matches!(
                    join.join_type,
                    JoinType::Left | JoinType::LeftSingle | JoinType::Full | JoinType::FullAsof
                ) {
                    if can_filter_null(
                        &predicate,
                        &right_prop.output_columns,
                        &join.join_type,
                        metadata.clone(),
                        func_ctx,
                    )? || can_push_runtime_filter_into_null_supplying_side(
                        &predicate,
                        &right_prop.output_columns,
                        &join.join_type,
                        metadata.clone(),
                        func_ctx,
                    )? {
                        if may_reveal_view_hidden_rows {
                            right_view_guarded_push_down.push(predicate);
                        } else {
                            right_push_down.push(predicate);
                        }
                    } else {
                        original_predicates.push(predicate);
                    }
                } else {
                    if may_reveal_view_hidden_rows {
                        right_view_guarded_push_down.push(predicate);
                    } else {
                        right_push_down.push(predicate);
                    }
                }
            }
            JoinPredicate::Other(_) => original_predicates.push(predicate),
            JoinPredicate::Both { is_equal_op, .. } => {
                if matches!(join.join_type, JoinType::Inner | JoinType::Cross)
                    || join.single_to_inner.is_some()
                {
                    if is_equal_op {
                        push_down_predicates.push(predicate);
                    } else {
                        non_equi_predicates.push(predicate);
                    }
                    if join.join_type == JoinType::Cross {
                        join.join_type = JoinType::Inner;
                    }
                } else {
                    original_predicates.push(predicate);
                }
            }
        }
    }

    if original_predicates.len() == original_predicates_count {
        return Ok((false, s_expr.clone()));
    }

    if !matches!(join.join_type, JoinType::Full | JoinType::FullAsof)
        && !join.has_null_equi_condition()
    {
        // Infer new predicate and push down filter.
        for equi_condition in join.equi_conditions.iter() {
            let left = equi_condition.left.clone();
            let right = equi_condition.right.clone();
            push_down_predicates.push(ScalarExpr::FunctionCall(FunctionCall::new(
                None,
                String::from(ComparisonOp::Equal.to_func_name()),
                vec![],
                vec![left, right],
            )?));
        }
        join.equi_conditions.clear();
        match join.join_type {
            JoinType::Left | JoinType::LeftSingle => {
                push_down_predicates.extend(left_push_down);
                left_push_down = vec![];
            }
            JoinType::Right | JoinType::RightSingle => {
                push_down_predicates.extend(right_push_down);
                right_push_down = vec![];
            }
            _ => {
                push_down_predicates.extend(left_push_down);
                left_push_down = vec![];
                push_down_predicates.extend(right_push_down);
                right_push_down = vec![];
            }
        }
        let join_prop = JoinProperty::new(&left_prop.output_columns, &right_prop.output_columns);
        let mut infer_filter = InferFilterOptimizer::new(Some(join_prop));
        push_down_predicates = infer_filter.optimize(push_down_predicates)?;
    }

    let mut all_push_down = vec![];
    for predicate in push_down_predicates.into_iter() {
        if is_falsy(&predicate) {
            left_push_down = vec![false_constant()];
            right_push_down = vec![false_constant()];
            break;
        }
        let pred = JoinPredicate::new(&predicate, &left_prop, &right_prop);
        match pred {
            JoinPredicate::ALL(_) => {
                all_push_down.push(predicate);
            }
            JoinPredicate::Left(_) => {
                left_push_down.push(predicate);
            }
            JoinPredicate::Right(_) => {
                right_push_down.push(predicate);
            }
            JoinPredicate::Both {
                left,
                right,
                is_equal_op: true,
            } => {
                join.equi_conditions.push(JoinEquiCondition::new(
                    left.into_owned(),
                    right.into_owned(),
                    false,
                ));
            }
            // A comparison other than `=` is not a hash key; keep it as a join condition.
            JoinPredicate::Both {
                is_equal_op: false, ..
            } => non_equi_predicates.push(predicate),
            _ => original_predicates.push(predicate),
        }
    }
    join.non_equi_conditions.extend(non_equi_predicates);
    left_push_down.extend(left_view_guarded_push_down);
    right_push_down.extend(right_view_guarded_push_down);
    if !all_push_down.is_empty() {
        left_push_down.extend(all_push_down.clone());
        right_push_down.extend(all_push_down);
    }

    let mut left_child = join_expr.child(0)?.clone();
    let mut right_child = join_expr.child(1)?.clone();

    if !left_push_down.is_empty() {
        left_child = SExpr::create_unary(
            Arc::new(
                Filter {
                    predicates: left_push_down,
                }
                .into(),
            ),
            Arc::new(left_child),
        );
    }

    if !right_push_down.is_empty() {
        right_child = SExpr::create_unary(
            Arc::new(
                Filter {
                    predicates: right_push_down,
                }
                .into(),
            ),
            Arc::new(right_child),
        );
    }

    let mut result = SExpr::create_binary(
        Arc::new(join.into()),
        Arc::new(left_child),
        Arc::new(right_child),
    );

    if !original_predicates.is_empty() {
        result = SExpr::create_unary(
            Arc::new(
                Filter {
                    predicates: original_predicates,
                }
                .into(),
            ),
            Arc::new(result),
        );
    }

    Ok((true, result))
}
