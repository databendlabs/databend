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

use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::ExprVisitor;
use crate::optimizer::ir::PExpr;
use crate::optimizer::ir::Physical;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::VisitAction;
use crate::plans::PhysicalRelOperator;
use crate::plans::spatial_join_gate;

/// Finalize derived spatial join annotations after logical rewrites have settled.
pub struct FinalizeSpatialJoinOptimizer {
    ctx: Arc<OptimizerContext>,
}

impl FinalizeSpatialJoinOptimizer {
    pub fn new(ctx: Arc<OptimizerContext>) -> Self {
        Self { ctx }
    }

    pub fn optimize_sync(&mut self, s_expr: PExpr) -> Result<PExpr> {
        if !self
            .ctx
            .get_table_ctx()
            .get_settings()
            .get_enable_spatial_join()?
        {
            return Ok(s_expr);
        }

        Ok(s_expr.accept(self)?.unwrap_or(s_expr))
    }
}

impl ExprVisitor<Physical> for FinalizeSpatialJoinOptimizer {
    fn visit(&mut self, _: &PExpr) -> Result<VisitAction<Physical>> {
        Ok(VisitAction::Continue)
    }

    fn post_visit(&mut self, s_expr: &PExpr) -> Result<VisitAction<Physical>> {
        if let PhysicalRelOperator::Join(join) = s_expr.plan() {
            let left_prop = RelExpr::with_p_expr(s_expr.left_child()).derive_relational_prop()?;
            let right_prop = RelExpr::with_p_expr(s_expr.right_child()).derive_relational_prop()?;
            let spatial_join = spatial_join_gate(
                join.join(),
                &left_prop.output_columns,
                &right_prop.output_columns,
            )
            .map(Box::new);

            if join.join().spatial_join != spatial_join {
                let mut join = join.clone();
                join.set_spatial_join(spatial_join);
                return Ok(VisitAction::Replace(
                    s_expr.replace_plan(Arc::new(PhysicalRelOperator::Join(join))),
                ));
            }
        }
        Ok(VisitAction::Continue)
    }
}

#[async_trait::async_trait]
impl Optimizer<PExpr> for FinalizeSpatialJoinOptimizer {
    fn name(&self) -> String {
        "FinalizeSpatialJoinOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: PExpr) -> Result<PExpr> {
        self.optimize_sync(s_expr)
    }
}
