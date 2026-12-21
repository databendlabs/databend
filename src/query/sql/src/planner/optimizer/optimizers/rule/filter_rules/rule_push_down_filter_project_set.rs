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

use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Filter;
use crate::plans::RelOp;
use crate::plans::RelOperator;

/// Input:   Filter
///           \
///            ProjectSet
///             \
///              *
///
/// Output:
/// (1)      ProjectSet
///           \
///            Filter
///             \
///              *
///
/// (2)
///          Filter(remaining)
///           \
///            ProjectSet
///             \
///              Filter(pushed down)
///               \
///                *
pub struct RulePushDownFilterProjectSet {
    id: RuleID,
    matchers: Vec<Matcher>,
}

impl RulePushDownFilterProjectSet {
    pub fn new() -> Self {
        Self {
            id: RuleID::PushDownFilterProjectSet,
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Filter,
                children: vec![Matcher::MatchOp {
                    op_type: RelOp::ProjectSet,
                    children: vec![Matcher::Leaf],
                }],
            }],
        }
    }
}

impl Rule for RulePushDownFilterProjectSet {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let RelOperator::Filter(filter) = s_expr.plan() else {
            return Ok(());
        };
        let project_set_expr = s_expr.child(0)?;
        let RelOperator::ProjectSet(project_set) = project_set_expr.plan() else {
            return Ok(());
        };
        // A set-returning function evaluates its arguments, such as `running_difference(v)`,
        // on the input block. A filter moved below it would also remove the rows they read.
        if project_set
            .srfs
            .iter()
            .any(|item| item.scalar.depends_on_other_rows())
        {
            return Ok(());
        }
        let project_set_child_prop =
            RelExpr::with_s_expr(project_set_expr).derive_relational_prop_child(0)?;
        let mut pushed_down_predicates = vec![];
        let mut remaining_predicates = vec![];
        for pred in filter.predicates.iter().cloned() {
            let pred_used_columns = pred.used_columns();
            if pred_used_columns.is_subset(&project_set_child_prop.output_columns)
                && !pred.has_set_returning_function()
            {
                pushed_down_predicates.push(pred);
            } else {
                remaining_predicates.push(pred)
            }
        }
        if !pushed_down_predicates.is_empty() {
            let pushed_down_filter = Filter {
                predicates: pushed_down_predicates,
            };
            let mut result = if remaining_predicates.is_empty() {
                SExpr::create_unary(
                    project_set_expr.plan.clone(),
                    Arc::new(SExpr::create_unary(
                        Arc::new(pushed_down_filter.into()),
                        project_set_expr.unary_child_arc(),
                    )),
                )
            } else {
                let remaining_filter = Filter {
                    predicates: remaining_predicates,
                };
                SExpr::create_unary(
                    Arc::new(remaining_filter.into()),
                    Arc::new(SExpr::create_unary(
                        project_set_expr.plan.clone(),
                        Arc::new(SExpr::create_unary(
                            Arc::new(pushed_down_filter.into()),
                            project_set_expr.unary_child_arc(),
                        )),
                    )),
                )
            };
            result.set_applied_rule(&self.id);
            state.add_result(result);
        }
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

impl Default for RulePushDownFilterProjectSet {
    fn default() -> Self {
        Self::new()
    }
}
