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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::PExpr;
use crate::plans::Exchange;
use crate::plans::JoinEquiCondition;
use crate::plans::Operator;
use crate::plans::PhysicalRelOperator;
use crate::plans::RelOp;
pub struct BroadcastToShuffleOptimizer {
    pub matcher: Matcher,
}

impl BroadcastToShuffleOptimizer {
    pub fn create() -> Self {
        Self {
            matcher: Self::matcher(),
        }
    }

    pub fn is_broadcast(&self, s_expr: &PExpr) -> Result<bool> {
        let right = s_expr.child(1)?;
        Ok(matches!(
            right.plan(),
            PhysicalRelOperator::Exchange(Exchange::Broadcast)
        ))
    }

    pub fn optimize(&self, s_expr: &PExpr) -> Result<PExpr> {
        let right_exchange = s_expr.child(1)?;
        assert_eq!(right_exchange.children.len(), 1);

        let PhysicalRelOperator::Join(join) = s_expr.plan() else {
            return Err(ErrorCode::Internal(format!(
                "Cannot downcast {:?} to Join",
                s_expr.plan().rel_op()
            )));
        };

        let (left_conditions, right_conditions): (Vec<_>, Vec<_>) = join
            .equi_conditions
            .iter()
            .map(JoinEquiCondition::shuffle_keys)
            .unzip();

        let new_join_children = vec![
            Arc::new(PExpr::create_unary(
                Arc::new(PhysicalRelOperator::Exchange(Exchange::NodeToNodeHash(
                    left_conditions,
                ))),
                s_expr.left_child_arc(),
            )),
            Arc::new(PExpr::create_unary(
                Arc::new(PhysicalRelOperator::Exchange(Exchange::NodeToNodeHash(
                    right_conditions,
                ))),
                right_exchange.unary_child_arc(),
            )),
        ];
        Ok(s_expr.replace_children(new_join_children))
    }

    fn matcher() -> Matcher {
        // Input:
        //         Join
        //         /  \
        //        /    \
        //          Exchange
        //        (Broadcast)
        //      |       |
        //      *       *
        // Output:
        //         Join
        //         /  \
        //        /    \
        // Exchange    Exchange
        // (Shuffle)   (Shuffle)
        //    |           |
        //    *           *
        Matcher::MatchOp {
            op_type: RelOp::Join,
            children: vec![Matcher::Leaf, Matcher::MatchOp {
                op_type: RelOp::Exchange,
                children: vec![Matcher::Leaf],
            }],
        }
    }
}
