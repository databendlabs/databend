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

use databend_common_exception::Result;

use crate::optimizer::Optimizer;
use crate::optimizer::ir::ExprVisitor;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::VisitAction;
use crate::plans::JoinType;
use crate::plans::RelOperator;

// The SingleToInnerOptimizer will convert some single join to inner join.
pub struct SingleToInnerOptimizer {}

impl SingleToInnerOptimizer {
    pub fn new() -> Self {
        SingleToInnerOptimizer {}
    }

    pub fn optimize_sync(&mut self, s_expr: SExpr) -> Result<SExpr> {
        Ok(s_expr.accept(self)?.unwrap_or(s_expr))
    }
}

impl ExprVisitor for SingleToInnerOptimizer {
    fn visit(&mut self, _: &SExpr) -> Result<VisitAction> {
        Ok(VisitAction::Continue)
    }

    fn post_visit(&mut self, s_expr: &SExpr) -> Result<VisitAction> {
        if let RelOperator::Join(join) = s_expr.plan()
            && join.single_to_inner.is_some()
            && join.join_type != JoinType::Inner
        {
            let mut join = join.clone();
            join.join_type = JoinType::Inner;
            return Ok(VisitAction::Replace(s_expr.replace_plan(join)));
        }
        Ok(VisitAction::Continue)
    }
}

impl Default for SingleToInnerOptimizer {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl Optimizer for SingleToInnerOptimizer {
    fn name(&self) -> String {
        "SingleToInnerOptimizer".to_string()
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.optimize_sync(s_expr)
    }
}
