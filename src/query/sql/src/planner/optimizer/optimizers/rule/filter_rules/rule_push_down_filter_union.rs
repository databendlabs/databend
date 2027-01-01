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

use ahash::HashMap;
use databend_common_exception::Result;

use crate::Symbol;
use crate::Visibility;
use crate::binder::ColumnBindingBuilder;
use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::plans::Filter;
use crate::plans::RelOp;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::VisitorMut;
use crate::plans::walk_expr_mut;

// For a union query, it's not allowed to add `filter` after union
// Such as: `(select * from t1 union all select * from t2) where a > 1`, it's invalid.
// However, it's possible to have `filter` after `union` when involved `view`
// Such as: `create view v_t as (select * from t1 union all select * from t2)`.
// Then use the view with filter, `select * from v_t where a > 1`;
// So it'll be efficient to push down `filter` to `union`, reduce the size of data to pull from table.
pub struct RulePushDownFilterUnion {
    id: RuleID,
    matchers: Vec<Matcher>,
}

impl RulePushDownFilterUnion {
    pub fn new() -> Self {
        Self {
            id: RuleID::PushDownFilterUnion,
            // Filter
            //  \
            //   UnionAll
            //     /  \
            //   ...   ...
            matchers: vec![Matcher::MatchOp {
                op_type: RelOp::Filter,
                children: vec![Matcher::MatchOp {
                    op_type: RelOp::UnionAll,
                    children: vec![Matcher::Leaf, Matcher::Leaf],
                }],
            }],
        }
    }
}

impl Rule for RulePushDownFilterUnion {
    fn id(&self) -> RuleID {
        self.id
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        let RelOperator::Filter(filter) = s_expr.plan() else {
            return Ok(());
        };
        let union_s_expr = s_expr.child(0)?;
        let RelOperator::UnionAll(union) = union_s_expr.plan() else {
            return Ok(());
        };
        if !union.cte_scan_names.is_empty() {
            // If the union has cte scan names, it's not allowed to push down filter.
            state.add_result(s_expr.clone());
            return Ok(());
        }

        let mut union_children = [
            union_s_expr.left_child_arc(),
            union_s_expr.right_child_arc(),
        ];

        // Add filter to union children
        for (union_side, union_sexpr) in [&union.left_outputs, &union.right_outputs]
            .into_iter()
            .zip(union_children.iter_mut())
        {
            // Create a filter which matches union's right child.
            let replacements: HashMap<Symbol, UnionOutputReplacement> = union
                .output_indexes
                .iter()
                .zip(union_side.iter())
                .map(|(index, side)| {
                    let replacement = match &side.1 {
                        Some(expr) => UnionOutputReplacement::Scalar(Box::new(expr.clone())),
                        None => UnionOutputReplacement::Column(side.0),
                    };
                    (*index, replacement)
                })
                .collect();

            let new_predicates = filter
                .predicates
                .iter()
                .map(|predicate| replace_union_output(&replacements, predicate.clone()))
                .collect::<Result<Vec<_>>>()?;

            let filter = Filter {
                predicates: new_predicates,
            };

            *union_sexpr = Arc::new(SExpr::create_unary(
                Arc::new(filter.into()),
                union_sexpr.clone(),
            ));
        }

        // Create a filter which matches union's right child.
        let [union_left_child, union_right_child] = union_children;
        let result = SExpr::create_binary(
            union_s_expr.plan.clone(),
            union_left_child,
            union_right_child,
        );
        state.add_result(result);

        Ok(())
    }

    fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }
}

enum UnionOutputReplacement {
    Column(Symbol),
    Scalar(Box<ScalarExpr>),
}

fn replace_union_output(
    replacements: &HashMap<Symbol, UnionOutputReplacement>,
    mut scalar: ScalarExpr,
) -> Result<ScalarExpr> {
    struct ReplaceColumnVisitor<'a> {
        replacements: &'a HashMap<Symbol, UnionOutputReplacement>,
    }

    impl VisitorMut<'_> for ReplaceColumnVisitor<'_> {
        fn visit(&mut self, expr: &mut ScalarExpr) -> Result<()> {
            if let ScalarExpr::BoundColumnRef(column) = expr {
                let index = column.column.index;
                if let Some(replacement) = self.replacements.get(&index) {
                    match replacement {
                        UnionOutputReplacement::Column(new_index) => {
                            let new_column = ColumnBindingBuilder::new(
                                column.column.column_name.clone(),
                                *new_index,
                                column.column.data_type.clone(),
                                Visibility::Visible,
                            )
                            .virtual_expr(column.column.virtual_expr.clone())
                            .build();
                            column.column = new_column;
                        }
                        UnionOutputReplacement::Scalar(new_scalar) => {
                            *expr = new_scalar.as_ref().clone();
                        }
                    }
                    return Ok(());
                }
            }
            walk_expr_mut(self, expr)
        }
    }

    let mut visitor = ReplaceColumnVisitor { replacements };
    visitor.visit(&mut scalar)?;

    Ok(scalar)
}

impl Default for RulePushDownFilterUnion {
    fn default() -> Self {
        Self::new()
    }
}
