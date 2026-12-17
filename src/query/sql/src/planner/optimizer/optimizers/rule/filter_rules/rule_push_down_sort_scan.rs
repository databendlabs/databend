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

use crate::match_op;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::RelOperator;
use crate::plans::SortItem;

/// Matches: (Sort | TopN) -> [EvalScalar ->] Scan
///
/// Push down order_by and limit from Sort/TopN to Scan.
/// When `secure_predicates` has not been applied by prewhere, limit is not
/// pushed down because storage TopK pruning would return N rows before RAP row
/// selection, then secure predicates filter them further, yielding fewer rows
/// than requested.
pub struct RulePushDownSortScan {
    id: RuleID,
    matchers: Vec<Matcher>,
}

impl RulePushDownSortScan {
    pub fn new() -> Self {
        Self {
            id: RuleID::PushDownSortScan,
            matchers: vec![
                match_op!(Sort -> Scan),
                match_op!(Sort -> EvalScalar -> Scan),
                match_op!(TopN -> Scan),
                match_op!(TopN -> EvalScalar -> Scan),
            ],
        }
    }
}

impl Rule for RulePushDownSortScan {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let (sort_items, sort_limit): (&[SortItem], Option<usize>) = match s_expr.plan() {
            RelOperator::Sort(sort) => (&sort.items, sort.limit),
            RelOperator::TopN(top_n) => (&top_n.items, Some(top_n.candidate_count())),
            _ => unreachable!(),
        };
        let child = s_expr.child(0)?;

        let (eval_scalar, scan) = match child.plan() {
            RelOperator::Scan(scan) => (None, scan),
            RelOperator::EvalScalar(_) => {
                let RelOperator::Scan(scan) = child.child(0)?.plan() else {
                    return Ok(());
                };
                (Some(child.plan.clone()), scan)
            }
            _ => unreachable!(),
        };

        let mut scan = scan.clone();
        if scan.order_by.is_none() {
            scan.order_by = Some(sort_items.to_vec());
        }

        let can_push_limit = !scan.has_secure_predicates_not_applied_by_prewhere();

        if can_push_limit {
            if let Some(limit) = sort_limit {
                scan.limit = Some(scan.limit.map_or(limit, |c| cmp::max(c, limit)));
            }
        }

        let scan_expr = SExpr::create_leaf(Arc::new(RelOperator::Scan(scan)));
        let new_child_expr = if let Some(eval_scalar) = eval_scalar {
            SExpr::create_unary(eval_scalar, Arc::new(scan_expr))
        } else {
            scan_expr
        };

        let mut result = s_expr.replace_children(vec![Arc::new(new_child_expr)]);

        result.set_applied_rule(&self.id);
        state.add_result(result);
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

impl Default for RulePushDownSortScan {
    fn default() -> Self {
        Self::new()
    }
}
