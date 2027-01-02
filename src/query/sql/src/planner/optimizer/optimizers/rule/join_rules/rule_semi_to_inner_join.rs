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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::conversion::classify_conversion;

use crate::ScalarExpr;
use crate::Symbol;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::RelOp;
use crate::plans::RelOperator;

pub struct RuleSemiToInnerJoin {
    id: RuleID,
    matchers: Vec<Matcher>,
}

impl RuleSemiToInnerJoin {
    pub fn new() -> Self {
        Self {
            id: RuleID::SemiToInnerJoin,
            // Join
            // |  \
            // *   *
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Join,
                children: vec![Matcher::Leaf, Matcher::Leaf],
            }],
        }
    }
}

impl Rule for RuleSemiToInnerJoin {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let RelOperator::Join(join) = s_expr.plan() else {
            return Ok(());
        };
        if !matches!(join.join_type, JoinType::LeftSemi | JoinType::RightSemi) {
            return Ok(());
        }

        if join.equi_conditions.is_empty() || join.has_null_equi_condition() {
            return Ok(());
        }

        let build_join_keys = join.equi_conditions.iter().map(|condition| {
            if join.join_type == JoinType::LeftSemi {
                &condition.right
            } else {
                &condition.left
            }
        });

        let mut build_join_key_cols = HashSet::with_capacity(join.equi_conditions.len());
        for key in build_join_keys {
            if let Some(column) = join_key_column(key) {
                build_join_key_cols.insert(column);
            }
        }

        let child = if join.join_type == JoinType::LeftSemi {
            s_expr.child(1)?
        } else {
            s_expr.child(0)?
        };

        // When every `GROUP BY` key of the aggregated subquery side is matched by a standard
        // (`!is_null_equal`) equality condition via a lossless injective key expression, the
        // subquery outputs at most one non-null row per distinct key tuple and standard `=`
        // never matches `NULL` even on nullable columns (such as Iceberg or nullable FUSE tables).
        // Rewriting `SEMI -> INNER` is therefore exact and unlocks full DPhyp join reordering
        // and runtime filter propagation (e.g. TPC-H Q18 `IN (SELECT ... GROUP BY ... HAVING ...)`).
        let mut has_group_by_keys = false;
        let mut can_rewrite = true;
        visit_group_by_keys(child, &mut |key| {
            has_group_by_keys = true;
            if !build_join_key_cols.contains(&key) {
                can_rewrite = false;
            }
        })?;

        if has_group_by_keys && can_rewrite {
            let join = Join {
                join_type: JoinType::Inner,
                ..join.clone()
            };
            let mut join_expr = SExpr::create_binary(
                Arc::new(join.into()),
                s_expr.left_child_arc(),
                s_expr.right_child_arc(),
            );
            join_expr.set_applied_rule(&self.id);
            state.add_result(join_expr);
        }
        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

fn visit_group_by_keys(child: &SExpr, visitor: &mut impl FnMut(Symbol)) -> Result<()> {
    match child.plan() {
        RelOperator::EvalScalar(_)
        | RelOperator::Filter(_)
        | RelOperator::Window(_)
        | RelOperator::WindowGroup(_) => {
            visit_group_by_keys(child.child(0)?, visitor)?;
        }
        RelOperator::Aggregate(agg) => {
            for item in agg.group_items.iter() {
                visitor(item.index);
            }
        }
        RelOperator::Sort(_)
        | RelOperator::Limit(_)
        | RelOperator::TopN(_)
        | RelOperator::UnionAll(_)
        | RelOperator::DummyTableScan(_)
        | RelOperator::ProjectSet(_)
        | RelOperator::ConstantTableScan(_)
        | RelOperator::ExpressionScan(_)
        | RelOperator::CacheScan(_)
        | RelOperator::Udf(_)
        | RelOperator::Scan(_)
        | RelOperator::AsyncFunction(_)
        | RelOperator::Join(_)
        | RelOperator::RecursiveCteScan(_)
        | RelOperator::Mutation(_)
        | RelOperator::MutationSource(_)
        | RelOperator::MaterializedCTE(_)
        | RelOperator::MaterializedCTERef(_)
        | RelOperator::Sequence(_) => {}
    }
    Ok(())
}

fn join_key_column(condition: &ScalarExpr) -> Option<Symbol> {
    match condition {
        ScalarExpr::BoundColumnRef(c) => Some(c.column.index),
        ScalarExpr::CastExpr(expr)
            if !expr.is_try
                && classify_conversion(&expr.argument.data_type(), &expr.target_type)
                    .is_lossless_injective() =>
        {
            join_key_column(&expr.argument)
        }
        _ => None,
    }
}

impl Default for RuleSemiToInnerJoin {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;

    use super::*;
    use crate::ColumnBindingBuilder;
    use crate::Visibility;
    use crate::plans::Aggregate;
    use crate::plans::BoundColumnRef;
    use crate::plans::CastExpr;
    use crate::plans::DummyTableScan;
    use crate::plans::JoinEquiCondition;
    use crate::plans::ScalarItem;

    fn col_ref(name: &str, idx: usize, ty: DataType) -> ScalarExpr {
        ScalarExpr::BoundColumnRef(BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                name.to_string(),
                Symbol::new(idx),
                Box::new(ty),
                Visibility::Visible,
            )
            .build(),
        })
    }

    #[test]
    fn test_nullable_grouped_semi_join_rewrites_to_inner_and_guards_lossy_casts() -> Result<()> {
        let nullable_i64 = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int64)));
        let probe = Arc::new(SExpr::create_leaf(DummyTableScan::new()));
        let agg = SExpr::create_unary(
            Aggregate {
                group_items: vec![ScalarItem {
                    scalar: col_ref("k_sub", 2, nullable_i64.clone()),
                    index: Symbol::new(2),
                }],
                ..Default::default()
            },
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );

        let semi = SExpr::create_binary(
            Join {
                join_type: JoinType::LeftSemi,
                equi_conditions: vec![JoinEquiCondition {
                    left: col_ref("k_probe", 1, nullable_i64.clone()),
                    right: col_ref("k_sub", 2, nullable_i64.clone()),
                    is_null_equal: false,
                }],
                ..Default::default()
            },
            probe.clone(),
            Arc::new(agg),
        );

        let rule = RuleSemiToInnerJoin::new();
        let mut state = TransformResult::new();
        rule.apply(&semi, &mut state)?;
        assert_eq!(state.results().len(), 1);
        let RelOperator::Join(rewritten) = state.results()[0].plan() else {
            panic!("expected Join");
        };
        assert_eq!(rewritten.join_type, JoinType::Inner);

        // Lossy `String -> Int64` cast on a `String` group-by key must NOT rewrite (`'01'` vs `'1'`).
        let agg_str = SExpr::create_unary(
            Aggregate {
                group_items: vec![ScalarItem {
                    scalar: col_ref("s_sub", 3, DataType::String),
                    index: Symbol::new(3),
                }],
                ..Default::default()
            },
            Arc::new(SExpr::create_leaf(DummyTableScan::new())),
        );
        let lossy_semi = SExpr::create_binary(
            Join {
                join_type: JoinType::LeftSemi,
                equi_conditions: vec![JoinEquiCondition {
                    left: col_ref("k_probe", 1, DataType::Number(NumberDataType::Int64)),
                    right: ScalarExpr::CastExpr(CastExpr {
                        span: None,
                        is_try: false,
                        argument: Box::new(col_ref("s_sub", 3, DataType::String)),
                        target_type: Box::new(DataType::Number(NumberDataType::Int64)),
                    }),
                    is_null_equal: false,
                }],
                ..Default::default()
            },
            probe,
            Arc::new(agg_str),
        );
        let mut lossy_state = TransformResult::new();
        rule.apply(&lossy_semi, &mut lossy_state)?;
        assert!(lossy_state.results().is_empty());

        Ok(())
    }
}
