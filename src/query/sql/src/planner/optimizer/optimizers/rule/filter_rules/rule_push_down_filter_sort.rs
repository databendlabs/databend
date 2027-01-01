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
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::RelOp;
use crate::plans::RelOperator;

/// Input:  Filter
///           \
///          Sort
///             \
///              *
///
/// Output: Sort
///           \
///          Filter
///             \
///              *
pub struct RulePushDownFilterSort {
    id: RuleID,
    matchers: Vec<Matcher>,
}

impl RulePushDownFilterSort {
    pub fn new() -> Self {
        Self {
            id: RuleID::PushDownFilterSort,
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Filter,
                children: vec![Matcher::MatchOp {
                    op_type: RelOp::Sort,
                    children: vec![Matcher::Leaf],
                }],
            }],
        }
    }
}

impl Rule for RulePushDownFilterSort {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let sort_expr = s_expr.child(0)?;
        let RelOperator::Sort(sort) = sort_expr.plan() else {
            return Ok(());
        };

        if sort.limit.is_some() {
            return Ok(());
        }

        let mut result = SExpr::create_unary(
            sort_expr.plan.clone(),
            Arc::new(SExpr::create_unary(
                s_expr.plan.clone(),
                sort_expr.unary_child_arc(),
            )),
        );
        result.set_applied_rule(&self.id);
        state.add_result(result);
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

impl Default for RulePushDownFilterSort {
    fn default() -> Self {
        Self::new()
    }
}
