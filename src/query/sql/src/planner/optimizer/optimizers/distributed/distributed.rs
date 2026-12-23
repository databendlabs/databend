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

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;

use crate::ColumnSet;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::Distribution;
use crate::optimizer::ir::PExpr;
use crate::optimizer::ir::PropertyEnforcer;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::RequiredProperty;
use crate::plans::Exchange;

/// DistributedOptimizer optimizes a query plan for distributed execution.
/// It only enforces distribution properties; Exchange-sensitive stage lowering
/// is applied after materialized CTE placement has been resolved.
///
/// TODO(leiysky): Consider deprecating this in favor of cascades planner for distributed optimization.
pub struct DistributedOptimizer {
    ctx: Arc<dyn TableContext>,
    output_columns: Option<ColumnSet>,
}

impl DistributedOptimizer {
    /// Create a new DistributedOptimizer
    pub fn new(opt_ctx: Arc<OptimizerContext>) -> Self {
        Self {
            ctx: opt_ctx.get_table_ctx(),
            output_columns: opt_ctx.get_output_columns(),
        }
    }

    /// Enforce distribution properties without lowering Exchange-sensitive
    /// operators into their partial and final stages.
    #[recursive::recursive]
    pub fn optimize(&self, s_expr: &PExpr) -> Result<PExpr> {
        // Step 1: Set the initial distribution requirement (Any)
        let required = RequiredProperty {
            distribution: Distribution::Any,
        };

        // Step 2: Enforce the property
        let enforcer = PropertyEnforcer::new(self.ctx.clone());
        let mut result = enforcer.require_property_with_columns(
            &required,
            s_expr,
            self.output_columns.as_ref(),
        )?;

        // Step 3: Check if the result satisfies the required distribution property
        let rel_expr = RelExpr::with_p_expr(&result);
        let physical_prop = rel_expr.derive_physical_prop()?;
        let root_required = RequiredProperty {
            distribution: Distribution::Serial,
        };

        // Step 4: If not satisfied, manually enforce serial distribution
        if !root_required.satisfied_by(&physical_prop) {
            // Add an Exchange::Merge operator
            result = PExpr::create_unary(Arc::new(Exchange::Merge.into()), Arc::new(result));
        }

        Ok(result)
    }
}
