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

use crate::MetadataRef;
use crate::binder::JoinPredicate;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::RelationalProperty;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::RuleFactory;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::RulePtr;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Filter;
use crate::plans::JoinRuntimeFilter;
use crate::plans::JoinType;
use crate::plans::RelOperator;
use crate::plans::RuntimeFilterOp;
use crate::plans::ScalarExpr;
use crate::plans::ScanRuntimeFilter;
use crate::plans::as_runtime_filter_predicate;
use crate::plans::range_runtime_filter_common_type;
use crate::plans::runtime_filter_predicate;

/// Filter push-down rules that move runtime filter predicates towards scans.
const PUSH_DOWN_RULES: [RuleID; 8] = [
    RuleID::PushDownFilterJoin,
    RuleID::PushDownFilterEvalScalar,
    RuleID::PushDownFilterUnion,
    RuleID::PushDownFilterAggregate,
    RuleID::PushDownFilterWindow,
    RuleID::PushDownFilterSort,
    RuleID::PushDownFilterProjectSet,
    RuleID::PushDownFilterAsyncFunction,
];

/// Plan join runtime filters with the filter push-down rules.
///
/// For every eligible equi condition of a join, this pass records a
/// [`JoinRuntimeFilter`] on the join and places the predicate
/// `__runtime_filter(id)(probe_key)` above the probe child. The ordinary
/// filter push-down rules then move the predicate down, rewriting it through
/// projections, unions, aggregates, windows and join equivalences. A predicate
/// that reaches a `Scan` becomes a [`ScanRuntimeFilter`] of that scan. A
/// predicate that cannot be pushed further is removed: runtime filters only
/// act at scans.
///
/// Joins are processed top-down. Pushing a predicate through a lower join can
/// rewrite that join's conditions, so a join creates its own runtime filters
/// only after the filters of the joins above it are placed.
///
/// The physical hash join decides which filters are actually built.
pub struct RuntimeFilterOptimizer {
    opt_ctx: Arc<OptimizerContext>,
}

impl RuntimeFilterOptimizer {
    pub const NAME: &'static str = "RuntimeFilterOptimizer";

    pub fn new(opt_ctx: Arc<OptimizerContext>) -> Self {
        Self { opt_ctx }
    }

    pub fn optimize_sync(&self, s_expr: SExpr) -> Result<SExpr> {
        let mut rules = Vec::with_capacity(PUSH_DOWN_RULES.len());
        for rule_id in PUSH_DOWN_RULES {
            let rule = RuleFactory::create_rule(rule_id, self.opt_ctx.clone())?;
            if !self.opt_ctx.is_optimizer_disabled(&rule.name()) {
                rules.push(rule);
            }
        }
        let metadata = self.opt_ctx.get_metadata();
        let planner = RuntimeFilterPlanner {
            metadata: &metadata,
            rules,
        };
        Ok(planner.optimize_expr(&s_expr)?.unwrap_or(s_expr))
    }
}

struct RuntimeFilterPlanner<'a> {
    metadata: &'a MetadataRef,
    rules: Vec<RulePtr>,
}

impl RuntimeFilterPlanner<'_> {
    #[recursive::recursive]
    /// Plans the filters of a join before visiting its children, so they can be pushed
    /// through lower joins. Returns `None` if nothing in `s_expr` changed.
    fn optimize_expr(&self, s_expr: &SExpr) -> Result<Option<SExpr>> {
        let rewritten = self.add_join_runtime_filters(s_expr)?;
        let current = rewritten.as_ref().unwrap_or(s_expr);
        let children = current.map_children(|child| self.optimize_expr(child))?;
        Ok(children.or(rewritten))
    }

    /// Returns `None` if the join gets no runtime filter.
    fn add_join_runtime_filters(&self, s_expr: &SExpr) -> Result<Option<SExpr>> {
        let RelOperator::Join(join) = s_expr.plan() else {
            return Ok(None);
        };
        if !supported_join_type(&join.join_type) || !join.runtime_filters.is_empty() {
            return Ok(None);
        }

        let mut join = join.clone();
        let mut predicates = vec![];
        for condition in join.equi_conditions.iter() {
            // A runtime filter drops NULL probe keys, which a null-safe equality can match.
            if condition.is_null_equal {
                continue;
            }
            let (probe_key, build_key) = condition.canonical_keys();
            // The predicate is moved like a filter, see `ScalarExpr::depends_on_other_rows`.
            if probe_key.used_columns().len() != 1 || probe_key.depends_on_other_rows() {
                continue;
            }
            let id = self.metadata.write().next_join_runtime_filter_key();
            join.runtime_filters.push(JoinRuntimeFilter {
                id,
                op: RuntimeFilterOp::Eq,
                probe_key: probe_key.clone(),
                build_key: build_key.clone(),
            });
            predicates.push(runtime_filter_predicate(id, probe_key.clone())?);
        }

        if supported_range_join_type(&join.join_type) && !join.non_equi_conditions.is_empty() {
            let rel_expr = RelExpr::with_s_expr(s_expr);
            let probe_prop = rel_expr.derive_relational_prop_child(0)?;
            let build_prop = rel_expr.derive_relational_prop_child(1)?;
            for condition in join.non_equi_conditions.iter() {
                let Some((op, probe_key, build_key)) =
                    extract_range_condition(condition, &probe_prop, &build_prop)
                else {
                    continue;
                };
                // The bound is evaluated once per build row, separately from the join
                // predicate, so both operands must be deterministic.
                if probe_key.used_columns().len() != 1
                    || probe_key.depends_on_other_rows()
                    || !probe_key.is_deterministic()
                    || build_key.used_columns().is_empty()
                    || build_key.depends_on_other_rows()
                    || !build_key.is_deterministic()
                    || build_key.has_subquery()
                {
                    continue;
                }
                if range_runtime_filter_common_type(
                    op,
                    probe_key.data_type().as_ref(),
                    build_key.data_type().as_ref(),
                )
                .is_none()
                {
                    continue;
                }
                let id = self.metadata.write().next_join_runtime_filter_key();
                join.runtime_filters.push(JoinRuntimeFilter {
                    id,
                    op,
                    probe_key: probe_key.clone(),
                    build_key: build_key.clone(),
                });
                predicates.push(runtime_filter_predicate(id, probe_key.clone())?);
            }
        }
        if predicates.is_empty() {
            return Ok(None);
        }

        let probe_side = self.push_down(predicates, s_expr.child(0)?.clone())?;
        let build_side = s_expr.right_child_arc();
        Ok(Some(
            s_expr
                .replace_plan(Arc::new(RelOperator::Join(join)))
                .replace_children([Arc::new(probe_side), build_side]),
        ))
    }

    /// Push runtime filter `predicates` into `child` and return the rewritten child.
    #[recursive::recursive]
    fn push_down(&self, predicates: Vec<ScalarExpr>, child: SExpr) -> Result<SExpr> {
        match child.plan() {
            // The same conditions as `RulePushDownFilterScan`.
            RelOperator::Scan(scan) if scan.depends_on_other_rows() => return Ok(child),
            RelOperator::Scan(scan) => {
                let mut scan = scan.clone();
                for predicate in predicates.iter() {
                    if let Some((id, probe_key)) = as_runtime_filter_predicate(predicate) {
                        scan.runtime_filters.push(ScanRuntimeFilter {
                            id,
                            probe_key: probe_key.clone(),
                        });
                    }
                }
                return Ok(child.replace_plan(Arc::new(RelOperator::Scan(scan))));
            }
            // Runtime filters commute with an ordinary filter, under the same conditions as
            // `RuleMergeFilter`.
            RelOperator::Filter(filter) if filter.depends_on_other_rows() => return Ok(child),
            RelOperator::Filter(_) => {
                let input = self.push_down(predicates, child.child(0)?.clone())?;
                return Ok(child.replace_children([Arc::new(input)]));
            }
            _ => {}
        }

        let input = SExpr::create_unary(
            Arc::new(RelOperator::Filter(Filter { predicates })),
            Arc::new(child.clone()),
        );
        for rule in self.rules.iter() {
            for (index, matcher) in rule.matchers().iter().enumerate() {
                if !matcher.matches(&input) {
                    continue;
                }
                let mut state = TransformResult::new();
                rule.apply_matcher(index, &input, &mut state)?;
                return match state.results().first() {
                    Some(result) => self.continue_push_down(result.clone()),
                    // The rule cannot move the predicates below this operator.
                    None => Ok(child),
                };
            }
        }
        // No rule moves a filter below this operator.
        Ok(child)
    }

    /// Continue pushing the runtime filters that a rule placed below an operator.
    ///
    /// A push-down rule leaves the predicates it cannot move in a filter at the
    /// root of its result; those runtime filters are removed. Predicates moved
    /// below the operator are in filters on its direct children.
    fn continue_push_down(&self, result: SExpr) -> Result<SExpr> {
        let (remaining, operator) = match result.plan() {
            RelOperator::Filter(filter) => {
                let (_, others) = split_runtime_filters(&filter.predicates);
                (others, result.child(0)?.clone())
            }
            _ => (vec![], result),
        };

        let mut children = Vec::with_capacity(operator.arity());
        for child in operator.children() {
            let child = match child.plan() {
                RelOperator::Filter(filter) => {
                    let (runtime_filters, others) = split_runtime_filters(&filter.predicates);
                    if runtime_filters.is_empty() {
                        child.clone()
                    } else {
                        let input = self.push_down(runtime_filters, child.child(0)?.clone())?;
                        wrap_filter(others, input)
                    }
                }
                _ => child.clone(),
            };
            children.push(Arc::new(child));
        }
        Ok(wrap_filter(remaining, operator.replace_children(children)))
    }
}

/// Join types whose probe side may drop rows that have no match on the build side.
fn supported_join_type(join_type: &JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::LeftSemi
            | JoinType::Right
            | JoinType::RightSemi
            | JoinType::RightAnti
            | JoinType::LeftMark
    )
}

fn supported_range_join_type(join_type: &JoinType) -> bool {
    matches!(
        join_type,
        JoinType::Inner
            | JoinType::LeftSemi
            | JoinType::Right
            | JoinType::RightSemi
            | JoinType::RightAnti
    )
}

fn extract_range_condition<'a>(
    expr: &'a ScalarExpr,
    probe_prop: &RelationalProperty,
    build_prop: &RelationalProperty,
) -> Option<(RuntimeFilterOp, &'a ScalarExpr, &'a ScalarExpr)> {
    let ScalarExpr::FunctionCall(func) = expr else {
        return None;
    };
    let op = RuntimeFilterOp::from_range_func_name(&func.func_name)?;
    let [lhs, rhs] = func.arguments.as_slice() else {
        return None;
    };
    match (
        JoinPredicate::new(lhs, probe_prop, build_prop),
        JoinPredicate::new(rhs, probe_prop, build_prop),
    ) {
        (JoinPredicate::Left(_), JoinPredicate::Right(_)) => Some((op, lhs, rhs)),
        (JoinPredicate::Right(_), JoinPredicate::Left(_)) => Some((op.reverse(), rhs, lhs)),
        _ => None,
    }
}

fn split_runtime_filters(predicates: &[ScalarExpr]) -> (Vec<ScalarExpr>, Vec<ScalarExpr>) {
    predicates
        .iter()
        .cloned()
        .partition(|predicate| as_runtime_filter_predicate(predicate).is_some())
}

fn wrap_filter(predicates: Vec<ScalarExpr>, input: SExpr) -> SExpr {
    if predicates.is_empty() {
        return input;
    }
    SExpr::create_unary(
        Arc::new(RelOperator::Filter(Filter { predicates })),
        Arc::new(input),
    )
}

#[async_trait::async_trait]
impl Optimizer for RuntimeFilterOptimizer {
    fn name(&self) -> String {
        Self::NAME.to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.optimize_sync(s_expr)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::ColumnSet;
    use crate::Metadata;
    use crate::Symbol;
    use crate::Visibility;
    use crate::plans::BoundColumnRef;
    use crate::plans::FunctionCall;
    use crate::plans::Join;
    use crate::plans::Scan;

    fn col(sym: usize, ty: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                format!("c{sym}"),
                Symbol::new(sym),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        })
    }

    fn prop(cols: &[usize]) -> RelationalProperty {
        RelationalProperty {
            output_columns: cols.iter().copied().map(Symbol::new).collect::<ColumnSet>(),
            outer_columns: ColumnSet::new(),
            used_columns: ColumnSet::new(),
            orderings: vec![],
            partition_orderings: None,
        }
    }

    #[test]
    fn test_range_condition_extraction_and_planner_guards() -> Result<()> {
        let i64_ty = DataType::Number(NumberDataType::Int64);
        let (p, b) = (col(0, DataType::Timestamp), col(1, DataType::Timestamp));
        let gte: ScalarExpr =
            FunctionCall::new(None, "gte", vec![], vec![p.clone(), b.clone()])?.into();
        let rev_lte: ScalarExpr =
            FunctionCall::new(None, "lte", vec![], vec![b.clone(), p.clone()])?.into();
        let rev_lt: ScalarExpr =
            FunctionCall::new(None, "lt", vec![], vec![b.clone(), p.clone()])?.into();
        assert_eq!(
            extract_range_condition(&gte, &prop(&[0]), &prop(&[1])),
            Some((RuntimeFilterOp::Gte, &p, &b))
        );
        assert_eq!(
            extract_range_condition(&rev_lte, &prop(&[0]), &prop(&[1])),
            Some((RuntimeFilterOp::Gte, &p, &b))
        );
        assert_eq!(
            extract_range_condition(&rev_lt, &prop(&[0]), &prop(&[1])),
            Some((RuntimeFilterOp::Gt, &p, &b))
        );

        let (a, a2, fp, lo, fb, sb) = (
            col(0, i64_ty.clone()),
            col(1, i64_ty.clone()),
            col(2, DataType::Boolean),
            col(3, i64_ty),
            col(4, DataType::Boolean),
            col(5, DataType::String),
        );
        let mixed: ScalarExpr = FunctionCall::new(None, "gt", vec![], vec![
            FunctionCall::new(None, "plus", vec![], vec![a.clone(), lo.clone()])?.into(),
            a.clone(),
        ])?
        .into();
        assert!(extract_range_condition(&mixed, &prop(&[0]), &prop(&[3])).is_none());

        let probe = SExpr::create_leaf(Scan {
            table_index: 0,
            columns: [0, 1, 2].into_iter().map(Symbol::new).collect(),
            ..Default::default()
        });
        let build = SExpr::create_leaf(Scan {
            table_index: 1,
            columns: [3, 4, 5].into_iter().map(Symbol::new).collect(),
            ..Default::default()
        });
        let metadata = Metadata::default_ref();
        let planner = RuntimeFilterPlanner {
            metadata: &metadata,
            rules: vec![],
        };

        // Reject multi-col probe, unsupported Boolean, and nondeterministic build operand (`rand()`).
        let multi: ScalarExpr = FunctionCall::new(None, "gte", vec![], vec![
            FunctionCall::new(None, "plus", vec![], vec![a.clone(), a2])?.into(),
            lo.clone(),
        ])?
        .into();
        let bool_cmp: ScalarExpr = FunctionCall::new(None, "gt", vec![], vec![fp, fb])?.into();
        let mixed_int_str: ScalarExpr =
            FunctionCall::new(None, "lt", vec![], vec![a.clone(), sb])?.into();
        let nondet: ScalarExpr = FunctionCall::new(None, "lt", vec![], vec![
            a.clone(),
            FunctionCall::new(None, "plus", vec![], vec![
                lo.clone(),
                FunctionCall::new(None, "rand", vec![], vec![])?.into(),
            ])?
            .into(),
        ])?
        .into();
        let valid: ScalarExpr = FunctionCall::new(None, "gte", vec![], vec![a, lo])?.into();

        for join in [
            Join {
                join_type: JoinType::Inner,
                non_equi_conditions: vec![multi, bool_cmp, mixed_int_str, nondet],
                ..Default::default()
            },
            Join {
                join_type: JoinType::LeftMark,
                non_equi_conditions: vec![valid.clone()],
                ..Default::default()
            },
            Join {
                join_type: JoinType::Left,
                non_equi_conditions: vec![valid.clone()],
                ..Default::default()
            },
            Join {
                join_type: JoinType::Full,
                non_equi_conditions: vec![valid],
                ..Default::default()
            },
        ] {
            let out = planner.optimize_expr(&SExpr::create_binary(
                Arc::new(join.into()),
                Arc::new(probe.clone()),
                Arc::new(build.clone()),
            ))?;
            assert!(out.is_none());
        }
        Ok(())
    }
}
