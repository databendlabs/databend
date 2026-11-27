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
use crate::optimizer::ir::PExpr;
use crate::plans::Exchange;
use crate::plans::JoinType;
use crate::plans::Limit;
use crate::plans::PhysicalRelOperator;
use crate::plans::RelOp;
use crate::plans::Sort;
use crate::plans::TopN;

pub struct SortAndLimitPushDownOptimizer {
    sort_matcher: Matcher,
    topn_matcher: Matcher,
    limit_matcher: Matcher,
}

impl SortAndLimitPushDownOptimizer {
    pub fn create() -> Self {
        Self {
            sort_matcher: Self::sort_matcher(),
            topn_matcher: Self::topn_matcher(),
            limit_matcher: Self::limit_matcher(),
        }
    }

    /// `limit` is already pushed down to `Sort`,
    /// so the TopN scenario is already contained in this pattern.
    fn sort_matcher() -> Matcher {
        // Input:
        //   Sort
        //    \
        //     Exchange
        //      \
        //       *
        // Output:
        //   Sort (after_exchange = true)
        //    \
        //     Exchange
        //      \
        //       Sort (after_exchange = false)
        //        \
        //         *
        Matcher::MatchOp {
            op_type: RelOp::Sort,
            children: vec![Matcher::MatchOp {
                op_type: RelOp::Exchange,
                children: vec![Matcher::Leaf],
            }],
        }
    }

    fn limit_matcher() -> Matcher {
        // Input:
        // Limit
        //  \
        //   Exchange
        //    \
        //     *
        // Output:
        // Limit
        //  \
        //   Exchange
        //    \
        //     Limit
        //      \
        //       *
        Matcher::MatchOp {
            op_type: RelOp::Limit,
            children: vec![Matcher::MatchOp {
                op_type: RelOp::Exchange,
                children: vec![Matcher::Leaf],
            }],
        }
    }

    /// TopN fuses `Limit + Sort`; split it into a final stage above the
    /// exchange and a partial stage below it.
    fn topn_matcher() -> Matcher {
        // Input:
        //   TopN
        //    \
        //     Exchange
        //      \
        //       *
        // Output:
        //   TopN (after_exchange = true)
        //    \
        //     Exchange
        //      \
        //       TopN (after_exchange = false)
        //        \
        //         *
        Matcher::MatchOp {
            op_type: RelOp::TopN,
            children: vec![Matcher::MatchOp {
                op_type: RelOp::Exchange,
                children: vec![Matcher::Leaf],
            }],
        }
    }

    pub fn optimize(&self, s_expr: PExpr) -> Result<PExpr> {
        Ok(self.rewrite(&s_expr)?.unwrap_or(s_expr))
    }

    /// Returns `None` if `s_expr` is unchanged.
    #[recursive::recursive]
    fn rewrite(&self, s_expr: &PExpr) -> Result<Option<PExpr>> {
        let mut rewritten = s_expr.map_children(|child| self.rewrite(child))?;
        if let Some(new_expr) = self.apply_sort(rewritten.as_ref().unwrap_or(s_expr))? {
            rewritten = Some(new_expr);
        }
        if let Some(new_expr) = self.apply_topn(rewritten.as_ref().unwrap_or(s_expr))? {
            rewritten = Some(new_expr);
        }
        if let Some(new_expr) = self.apply_limit(rewritten.as_ref().unwrap_or(s_expr))? {
            rewritten = Some(new_expr);
        }
        Ok(rewritten)
    }

    fn apply_sort(&self, s_expr: &PExpr) -> Result<Option<PExpr>> {
        if !self.sort_matcher.matches(s_expr) {
            return Ok(None);
        }

        let exchange_sexpr = s_expr.unary_child();

        match exchange_sexpr.plan() {
            PhysicalRelOperator::Exchange(exchange) => match exchange {
                // this is window shuffle sort or global hash join shuffle
                Exchange::NodeToNodeHash(_) | Exchange::GlobalHash(_) => return Ok(None),
                Exchange::Merge | Exchange::MergeSort => {}
                Exchange::Broadcast => unreachable!(),
            },
            _ => unreachable!(),
        }

        let sort = s_expr.plan.as_sort().unwrap();

        let new_exchange = PExpr::create_unary(
            Arc::new(Exchange::MergeSort.into()),
            PExpr::create_unary(
                Arc::new(
                    Sort {
                        after_exchange: Some(false),
                        ..sort.clone()
                    }
                    .into(),
                ),
                exchange_sexpr.unary_child_arc(),
            ),
        );
        Ok(Some(PExpr::create_unary(
            Arc::new(
                Sort {
                    after_exchange: Some(true),
                    ..sort.clone()
                }
                .into(),
            ),
            Arc::new(new_exchange),
        )))
    }

    fn apply_topn(&self, s_expr: &PExpr) -> Result<Option<PExpr>> {
        if !self.topn_matcher.matches(s_expr) {
            return Ok(None);
        }

        let exchange_sexpr = s_expr.unary_child();

        match exchange_sexpr.plan() {
            PhysicalRelOperator::Exchange(exchange) => match exchange {
                Exchange::NodeToNodeHash(_) | Exchange::GlobalHash(_) => return Ok(None),
                Exchange::Merge | Exchange::MergeSort => {}
                Exchange::Broadcast => unreachable!(),
            },
            _ => unreachable!(),
        }

        let top_n = s_expr.plan.as_top_n().unwrap();

        let new_exchange = PExpr::create_unary(
            Arc::new(Exchange::Merge.into()),
            PExpr::create_unary(
                Arc::new(
                    TopN {
                        after_exchange: Some(false),
                        ..top_n.clone()
                    }
                    .into(),
                ),
                exchange_sexpr.unary_child_arc(),
            ),
        );
        Ok(Some(PExpr::create_unary(
            Arc::new(
                TopN {
                    after_exchange: Some(true),
                    ..top_n.clone()
                }
                .into(),
            ),
            Arc::new(new_exchange),
        )))
    }

    fn apply_limit(&self, s_expr: &PExpr) -> Result<Option<PExpr>> {
        if !self.limit_matcher.matches(s_expr) {
            return Ok(None);
        }

        let exchange_sexpr = s_expr.child(0)?;
        let PhysicalRelOperator::Limit(limit) = s_expr.plan() else {
            unreachable!()
        };

        if limit.limit.is_none() {
            if limit.offset != 0 {
                // Only offset: SELECT number from numbers(1000) offset 100;
                return Ok(None);
            }

            // Dummy limit: remove limit.
            return Ok(Some(exchange_sexpr.clone()));
        }

        debug_assert!(exchange_sexpr.children.len() == 1);
        if Self::fragment_has_broadcast_right_or_anti_join(exchange_sexpr.child(0)?)? {
            return Ok(None);
        }
        let limit = Limit {
            limit: limit.limit.map(|v| v.saturating_add(limit.offset)),
            offset: 0,
            before_exchange: true,
            ..limit.clone()
        };
        let new_child =
            PExpr::create_unary(Arc::new(limit.into()), exchange_sexpr.unary_child_arc());
        let new_exchange = exchange_sexpr.replace_children([Arc::new(new_child)]);
        Ok(Some(s_expr.replace_children([Arc::new(new_exchange)])))
    }

    /// Returns true if the fragment rooted at `expr` (stopping at nested `Exchange` /
    /// `MaterializedCTE` boundaries) contains a broadcast `Right` or `RightAnti` join.
    /// Pushing a local `before_exchange` `Limit` into such a fragment lets one worker stop
    /// scanning probe blocks early while peer workers misclassify build rows that would have
    /// matched in those unscanned blocks as globally unmatched.
    #[recursive::recursive]
    fn fragment_has_broadcast_right_or_anti_join(expr: &PExpr) -> Result<bool> {
        match expr.plan() {
            PhysicalRelOperator::Exchange(_) | PhysicalRelOperator::MaterializedCTE(_) => Ok(false),
            PhysicalRelOperator::Sequence(_) => {
                Self::fragment_has_broadcast_right_or_anti_join(expr.child(1)?)
            }
            PhysicalRelOperator::Join(join) => {
                if matches!(join.join().join_type, JoinType::Right | JoinType::RightAnti)
                    && matches!(
                        expr.build_side_child().plan(),
                        PhysicalRelOperator::Exchange(Exchange::Broadcast)
                    )
                {
                    return Ok(true);
                }
                for child in &expr.children {
                    if Self::fragment_has_broadcast_right_or_anti_join(child)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            _ => {
                for child in &expr.children {
                    if Self::fragment_has_broadcast_right_or_anti_join(child)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plans::DummyTableScan;
    use crate::plans::Join;
    use crate::plans::PhysicalJoin;

    fn mk_join_limit_plan(join_type: JoinType, build_exchange: Exchange) -> PExpr {
        let probe = PExpr::create_leaf(DummyTableScan::new());
        let build = PExpr::create_unary(build_exchange, PExpr::create_leaf(DummyTableScan::new()));
        let join = PExpr::create_binary(
            PhysicalJoin::new(Join {
                join_type,
                ..Default::default()
            }),
            probe,
            build,
        );
        let merge = PExpr::create_unary(Exchange::Merge, join);
        PExpr::create_unary(
            Limit {
                before_exchange: false,
                limit: Some(2),
                offset: 1,
                lazy_columns: Default::default(),
            },
            merge,
        )
    }

    #[test]
    fn skips_local_limit_pushdown_over_broadcast_right_and_right_anti() -> Result<()> {
        let opt = SortAndLimitPushDownOptimizer::create();

        for jt in [JoinType::Right, JoinType::RightAnti] {
            let plan = mk_join_limit_plan(jt, Exchange::Broadcast);
            let out = opt.optimize(plan)?;
            assert!(matches!(
                out.child(0)?.child(0)?.plan(),
                PhysicalRelOperator::Join(_)
            ));
        }

        // RightSemi and Inner broadcast joins remain monotonic / safe for local limit pushdown.
        for jt in [JoinType::RightSemi, JoinType::Inner] {
            let plan = mk_join_limit_plan(jt, Exchange::Broadcast);
            let out = opt.optimize(plan)?;
            let PhysicalRelOperator::Limit(pushed) = out.child(0)?.child(0)?.plan() else {
                panic!("expected before_exchange Limit for {jt:?}");
            };
            assert!(pushed.before_exchange);
            assert_eq!(pushed.limit, Some(3));
        }

        // Shuffle Right join still allows local limit pushdown.
        let shuffle_right = mk_join_limit_plan(JoinType::Right, Exchange::NodeToNodeHash(vec![]));
        let out = opt.optimize(shuffle_right)?;
        assert!(matches!(
            out.child(0)?.child(0)?.plan(),
            PhysicalRelOperator::Limit(_)
        ));
        Ok(())
    }
}
