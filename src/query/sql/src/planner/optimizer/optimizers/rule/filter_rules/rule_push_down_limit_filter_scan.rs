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

use super::index_predicates::filter_evaluated_by_index_pruners;
use crate::match_op;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::RelOperator;

/// Matches: Limit -> [EvalScalar ->] Filter -> Scan
///
/// Push down limit to Scan when filter predicates use inverted_index or vector_index.
///
/// Note: When `secure_predicates` has not been applied by prewhere, this rule
/// bails out because storage would return N rows before RAP row selection, then
/// secure predicates filter them further, yielding fewer rows than requested.
pub struct RulePushDownLimitFilterScan {
    id: RuleID,
    matchers: Vec<Matcher>,
}

impl RulePushDownLimitFilterScan {
    pub fn new() -> Self {
        Self {
            id: RuleID::PushDownLimitFilterScan,
            matchers: vec![
                // Limit -> Filter -> Scan
                match_op!(Limit -> Filter -> Scan),
                // Limit -> EvalScalar -> Filter -> Scan
                match_op!(Limit -> EvalScalar -> Filter -> Scan),
            ],
        }
    }
}

impl Rule for RulePushDownLimitFilterScan {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let RelOperator::Limit(limit) = s_expr.plan() else {
            return Ok(());
        };
        let limit_child = s_expr.child(0)?;

        let (filter_expr, has_eval_scalar) = match limit_child.plan() {
            RelOperator::Filter(_) => (limit_child, false),
            RelOperator::EvalScalar(_) => (limit_child.child(0)?, true),
            _ => unreachable!(),
        };

        let RelOperator::Filter(filter) = filter_expr.plan() else {
            return Ok(());
        };
        let RelOperator::Scan(scan) = filter_expr.child(0)?.plan() else {
            return Ok(());
        };

        // The following conditions must be met to push down filter and limit for index:
        // 1. Scan must contain vector_index or inverted_index, because we can use the index
        //    to determine which rows in the block match, and the topn pruner can use this information
        //    to retain only the matched blocks.
        // 2. The number of `push_down_predicates` in Scan must be the same as the number of `predicates`
        //    in Filter to ensure that all filter conditions are pushed down.
        //    (Filter `predicates` has been pushed down in `RulePushDownFilterScan` rule.)
        // 3. Limit must have limit in order to prune unused blocks.
        // 4. RAP must already participate in row selection if present.
        let push_down_predicates_count = scan.push_down_predicates.as_ref().map_or(0, Vec::len);
        let has_inverted_index = scan.inverted_index.is_some();
        let has_vector_index = scan.vector_index.is_some();
        if (!has_inverted_index && !has_vector_index)
            || push_down_predicates_count != filter.predicates.len()
            || limit.limit.is_none()
            || !filter_evaluated_by_index_pruners(
                filter,
                has_inverted_index,
                has_vector_index,
                false,
            )
            || scan.has_secure_predicates_not_applied_by_prewhere()
        {
            return Ok(());
        }

        let mut scan = scan.clone();
        scan.limit = Some(limit.limit.unwrap() + limit.offset);
        let new_scan_expr = SExpr::create_leaf(Arc::new(RelOperator::Scan(scan)));
        let new_filter_expr = filter_expr.replace_children([Arc::new(new_scan_expr)]);
        let mut result = if has_eval_scalar {
            let new_eval_scalar_expr = limit_child.replace_children([Arc::new(new_filter_expr)]);
            s_expr.replace_children([Arc::new(new_eval_scalar_expr)])
        } else {
            s_expr.replace_children([Arc::new(new_filter_expr)])
        };

        result.set_applied_rule(&self.id);
        state.add_result(result);
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

impl Default for RulePushDownLimitFilterScan {
    fn default() -> Self {
        Self::new()
    }
}
