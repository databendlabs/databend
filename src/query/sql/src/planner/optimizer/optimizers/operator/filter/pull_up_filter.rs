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
use crate::ScalarExpr;
use crate::binder::into_conjunctions;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::operator::InferFilterOptimizer;
use crate::optimizer::optimizers::operator::NormalizeDisjunctiveFilterOptimizer;
use crate::plans::Filter;
use crate::plans::FunctionCall;
use crate::plans::JoinType;
use crate::plans::RelOperator;
use crate::plans::ScalarItem;
use crate::plans::WindowFuncType;

// The PullUpFilterOptimizer will pull up filters to the top of the plan tree and infer new filters.
pub struct PullUpFilterOptimizer {
    opt_ctx: Arc<OptimizerContext>,
    pub predicates: Vec<ScalarExpr>,
    pub metadata: MetadataRef,
}

impl PullUpFilterOptimizer {
    pub fn new(opt_ctx: Arc<OptimizerContext>) -> Self {
        let metadata = opt_ctx.get_metadata();
        PullUpFilterOptimizer {
            opt_ctx,
            predicates: vec![],
            metadata,
        }
    }

    pub fn optimize_sync(&mut self, s_expr: SExpr) -> Result<SExpr> {
        Ok(self.rewrite(&s_expr)?.unwrap_or(s_expr))
    }

    #[recursive::recursive]
    fn rewrite(&mut self, s_expr: &SExpr) -> Result<Option<SExpr>> {
        let pulled = self.pull_up(s_expr)?;
        self.finish(pulled, s_expr)
    }

    fn finish(&self, pulled: Option<SExpr>, s_expr: &SExpr) -> Result<Option<SExpr>> {
        if self.predicates.is_empty() {
            Ok(pulled)
        } else {
            let predicates = InferFilterOptimizer::new(None).optimize(self.predicates.clone())?;
            let predicates = NormalizeDisjunctiveFilterOptimizer::new().optimize(predicates)?;
            let filter = Filter { predicates };
            Ok(Some(SExpr::create_unary(
                Arc::new(filter.into()),
                Arc::new(pulled.unwrap_or_else(|| s_expr.clone())),
            )))
        }
    }

    #[recursive::recursive]
    fn pull_up(&mut self, s_expr: &SExpr) -> Result<Option<SExpr>> {
        match s_expr.plan.as_ref() {
            // Moving predicates across an operator that evaluates expressions depending on
            // other rows would change the rows that those expressions see.
            RelOperator::Filter(filter) if filter.depends_on_other_rows() => {
                self.pull_up_others(s_expr)
            }
            RelOperator::Join(join) if join.depends_on_other_rows() => self.pull_up_others(s_expr),
            RelOperator::EvalScalar(eval_scalar) if eval_scalar.depends_on_other_rows() => {
                self.pull_up_others(s_expr)
            }
            RelOperator::Filter(_) => self.pull_up_filter(s_expr),
            RelOperator::Join(join) if !join.is_lateral && !join.has_null_equi_condition() => {
                self.pull_up_join(s_expr)
            }
            RelOperator::EvalScalar(_) => self.pull_up_eval_scalar(s_expr),
            _ => self.pull_up_others(s_expr),
        }
    }

    fn pull_up_filter(&mut self, s_expr: &SExpr) -> Result<Option<SExpr>> {
        let RelOperator::Filter(filter) = s_expr.plan() else {
            unreachable!()
        };
        let child = self.pull_up(s_expr.unary_child())?;
        for predicate in filter.predicates.iter() {
            self.predicates.extend(into_conjunctions(predicate.clone()));
        }
        Ok(Some(child.unwrap_or_else(|| s_expr.unary_child().clone())))
    }

    fn pull_up_join(&mut self, s_expr: &SExpr) -> Result<Option<SExpr>> {
        let RelOperator::Join(join) = s_expr.plan() else {
            unreachable!()
        };
        let (left_need_pull_up, right_need_pull_up) = match join.join_type {
            JoinType::Inner | JoinType::Cross => (true, true),
            JoinType::Left | JoinType::LeftSingle | JoinType::LeftSemi | JoinType::LeftAnti => {
                (true, false)
            }
            JoinType::Right | JoinType::RightSingle | JoinType::RightSemi | JoinType::RightAnti => {
                (false, true)
            }
            _ => (false, false),
        };

        let mut left_pull_up = PullUpFilterOptimizer::new(self.opt_ctx.clone());
        let mut right_pull_up = PullUpFilterOptimizer::new(self.opt_ctx.clone());
        let mut left = left_pull_up.pull_up(s_expr.left_child())?;
        let mut right = right_pull_up.pull_up(s_expr.right_child())?;
        if left_need_pull_up {
            for predicate in left_pull_up.predicates {
                self.predicates.extend(into_conjunctions(predicate));
            }
        } else {
            left = left_pull_up.finish(left, s_expr.left_child())?;
        }
        if right_need_pull_up {
            for predicate in right_pull_up.predicates {
                self.predicates.extend(into_conjunctions(predicate));
            }
        } else {
            right = right_pull_up.finish(right, s_expr.right_child())?;
        }
        let pull_up_conditions = left_need_pull_up && right_need_pull_up;
        if !pull_up_conditions && left.is_none() && right.is_none() {
            return Ok(None);
        }
        let mut join = join.clone();
        if pull_up_conditions {
            for condition in std::mem::take(&mut join.equi_conditions) {
                let predicate = ScalarExpr::FunctionCall(FunctionCall::new(
                    None,
                    "eq".to_string(),
                    vec![],
                    vec![condition.left, condition.right],
                )?);
                self.predicates.push(predicate);
            }
            for predicate in std::mem::take(&mut join.non_equi_conditions) {
                self.predicates.extend(into_conjunctions(predicate));
            }
            join.join_type = JoinType::Cross;
        }
        let left = left.map_or_else(|| s_expr.left_child_arc(), Arc::new);
        let right = right.map_or_else(|| s_expr.right_child_arc(), Arc::new);
        Ok(Some(
            s_expr
                .replace_plan(Arc::new(join.into()))
                .replace_children([left, right]),
        ))
    }

    fn pull_up_eval_scalar(&mut self, s_expr: &SExpr) -> Result<Option<SExpr>> {
        let child = self.pull_up(s_expr.unary_child())?;
        if child.is_none() && self.predicates.is_empty() {
            return Ok(None);
        }
        let RelOperator::EvalScalar(eval_scalar) = s_expr.plan() else {
            unreachable!()
        };
        let mut eval_scalar = eval_scalar.clone();
        for predicate in self.predicates.iter_mut() {
            Self::replace_predicate(predicate, &mut eval_scalar.items, &self.metadata)?;
        }
        let child = child.map_or_else(|| s_expr.unary_child_arc(), Arc::new);
        Ok(Some(
            s_expr
                .replace_plan(Arc::new(eval_scalar.into()))
                .replace_children([child]),
        ))
    }

    fn pull_up_others(&mut self, s_expr: &SExpr) -> Result<Option<SExpr>> {
        s_expr.map_children(|child| PullUpFilterOptimizer::new(self.opt_ctx.clone()).rewrite(child))
    }

    #[recursive::recursive]
    fn replace_predicate(
        predicate: &mut ScalarExpr,
        items: &mut Vec<ScalarItem>,
        metadata: &MetadataRef,
    ) -> Result<()> {
        match predicate {
            ScalarExpr::BoundColumnRef(column) => {
                for item in items.iter() {
                    if item.index == column.column.index {
                        return Ok(());
                    }
                    if let ScalarExpr::BoundColumnRef(item_column) = &item.scalar {
                        if item_column.column.index == column.column.index {
                            column.column.index = item.index;
                            return Ok(());
                        }
                    }
                }

                let new_index = metadata.write().add_derived_column(
                    column.column.column_name.clone(),
                    *column.column.data_type.clone(),
                );
                let new_column = column.clone();
                items.push(ScalarItem {
                    scalar: ScalarExpr::BoundColumnRef(new_column),
                    index: new_index,
                });
                column.column.index = new_index;
            }
            ScalarExpr::WindowFunction(window) => {
                match &mut window.func {
                    WindowFuncType::Aggregate(agg) => {
                        for expr in agg.exprs_mut() {
                            Self::replace_predicate(expr, items, metadata)?;
                        }
                    }
                    WindowFuncType::LagLead(ll) => {
                        Self::replace_predicate(&mut ll.arg, items, metadata)?;
                        if let Some(default) = ll.default.as_mut() {
                            Self::replace_predicate(default, items, metadata)?;
                        }
                    }
                    WindowFuncType::NthValue(func) => {
                        Self::replace_predicate(&mut func.arg, items, metadata)?;
                    }
                    _ => (),
                };

                for window_partition_by in window.partition_by.iter_mut() {
                    Self::replace_predicate(window_partition_by, items, metadata)?;
                }

                for window_order_by in window.order_by.iter_mut() {
                    Self::replace_predicate(&mut window_order_by.expr, items, metadata)?;
                }
            }
            ScalarExpr::AggregateFunction(agg_func) => {
                for expr in agg_func.exprs_mut() {
                    Self::replace_predicate(expr, items, metadata)?;
                }
            }
            ScalarExpr::FunctionCall(func) => {
                for arg in func.arguments.iter_mut() {
                    Self::replace_predicate(arg, items, metadata)?;
                }
            }
            ScalarExpr::LambdaFunction(lambda_func) => {
                for arg in lambda_func.args.iter_mut() {
                    Self::replace_predicate(arg, items, metadata)?;
                }
            }
            ScalarExpr::CastExpr(cast) => {
                Self::replace_predicate(&mut cast.argument, items, metadata)?;
            }
            ScalarExpr::UDFCall(udf) => {
                for arg in udf.arguments.iter_mut() {
                    Self::replace_predicate(arg, items, metadata)?;
                }
            }
            ScalarExpr::UDFLambdaCall(udf) => {
                Self::replace_predicate(&mut udf.scalar, items, metadata)?;
            }
            _ => (),
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Optimizer for PullUpFilterOptimizer {
    fn name(&self) -> String {
        "PullUpFilterOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.optimize_sync(s_expr)
    }
}
