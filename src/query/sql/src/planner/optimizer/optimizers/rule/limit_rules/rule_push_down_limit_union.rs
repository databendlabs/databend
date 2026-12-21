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

use std::cmp;
use std::sync::Arc;

use databend_common_exception::Result;

use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Limit;
use crate::plans::RelOp;
use crate::plans::RelOperator;

pub struct RulePushDownLimitUnion {
    id: RuleID,
    matchers: Vec<Matcher>,
}

impl RulePushDownLimitUnion {
    pub fn new() -> Self {
        Self {
            id: RuleID::PushDownLimitUnion,
            // Limit
            //  \
            //   UnionAll
            //     /  \
            //   ...   ...
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Limit,
                children: vec![Matcher::MatchOp {
                    op_type: RelOp::UnionAll,
                    children: vec![Matcher::Leaf, Matcher::Leaf],
                }],
            }],
        }
    }
}

impl Rule for RulePushDownLimitUnion {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let RelOperator::Limit(limit) = s_expr.plan() else {
            return Ok(());
        };
        let union_s_expr = s_expr.child(0)?;

        if limit.limit.is_none() {
            return Ok(());
        }
        // Create limit which will be pushed down
        let limit_offset = limit.limit.unwrap() + limit.offset;
        let new_limit = Limit {
            limit: limit
                .limit
                .map(|origin_limit| cmp::max(origin_limit, limit_offset)),
            offset: 0,
            before_exchange: false,
            // Still complete row fetch using the original limit.
            lazy_columns: Default::default(),
        };

        // Add limit to union children
        let union_left_child = SExpr::create_unary(
            Arc::new(new_limit.clone().into()),
            union_s_expr.left_child_arc(),
        );
        let union_right_child =
            SExpr::create_unary(Arc::new(new_limit.into()), union_s_expr.right_child_arc());

        let result = SExpr::create_binary(
            union_s_expr.plan.clone(),
            union_left_child,
            union_right_child,
        );

        // Add original limit to top
        let mut result = s_expr.replace_children([Arc::new(result)]);
        result.set_applied_rule(&self.id);
        state.add_result(result);

        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

impl Default for RulePushDownLimitUnion {
    fn default() -> Self {
        Self::new()
    }
}
