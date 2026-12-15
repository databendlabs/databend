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
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Filter;
use crate::plans::ProjectSet;
use crate::plans::RelOp;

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
    metadata: MetadataRef,
}

impl RulePushDownFilterProjectSet {
    pub fn new(metadata: MetadataRef) -> Self {
        Self {
            id: RuleID::PushDownFilterProjectSet,
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Filter,
                children: vec![Matcher::MatchOp {
                    op_type: RelOp::ProjectSet,
                    children: vec![Matcher::Leaf],
                }],
            }],
            metadata,
        }
    }
}

impl Rule for RulePushDownFilterProjectSet {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let filter: Filter = s_expr.plan().clone().try_into()?;
        let project_set_expr = s_expr.child(0)?;
        let project_set: ProjectSet = project_set_expr.plan().clone().try_into()?;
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
        let metadata = self.metadata.read();
        for pred in filter.predicates.into_iter() {
            let pred_used_columns = pred.used_columns();
            // A set-returning function removes the rows for which it returns no values, so a
            // predicate that may reveal rows hidden by a view stays above it.
            if pred_used_columns.is_subset(&project_set_child_prop.output_columns)
                && !pred.has_set_returning_function()
                && !pred.may_reveal_view_hidden_rows(&metadata)
            {
                pushed_down_predicates.push(pred);
            } else {
                remaining_predicates.push(pred)
            }
        }
        drop(metadata);
        if !pushed_down_predicates.is_empty() {
            let pushed_down_filter = Filter {
                predicates: pushed_down_predicates,
            };
            let mut result = if remaining_predicates.is_empty() {
                SExpr::create_unary(
                    Arc::new(project_set.into()),
                    Arc::new(SExpr::create_unary(
                        Arc::new(pushed_down_filter.into()),
                        Arc::new(project_set_expr.child(0)?.clone()),
                    )),
                )
            } else {
                let remaining_filter = Filter {
                    predicates: remaining_predicates,
                };
                SExpr::create_unary(
                    Arc::new(remaining_filter.into()),
                    Arc::new(SExpr::create_unary(
                        Arc::new(project_set.into()),
                        Arc::new(SExpr::create_unary(
                            Arc::new(pushed_down_filter.into()),
                            Arc::new(project_set_expr.child(0)?.clone()),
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
