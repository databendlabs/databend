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

use super::catalog::StoredColumnCatalog;
use super::metrics;
use super::rewriter::PlanRewriter;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::SExpr;

/// Transparently rewrites query scalar expressions (especially `VARIANT` path extractions
/// and array/lambda computations) to matching persisted `STORED` computed columns on the
/// scanned base tables, allowing materialized `STORED` columns to act as accelerating indexes.
pub struct StoredColumnRewriteOptimizer {
    opt_ctx: Arc<OptimizerContext>,
}

impl StoredColumnRewriteOptimizer {
    pub fn new(opt_ctx: Arc<OptimizerContext>) -> Self {
        Self { opt_ctx }
    }
}

#[async_trait::async_trait]
impl Optimizer for StoredColumnRewriteOptimizer {
    fn name(&self) -> String {
        "StoredColumnRewriteOptimizer".to_string()
    }

    async fn optimize(&mut self, expr: SExpr) -> Result<SExpr> {
        let metadata_ref = self.opt_ctx.get_metadata();
        if !StoredColumnCatalog::has_any_stored_columns(&metadata_ref.read()) {
            return Ok(expr);
        }

        let ctx = self.opt_ctx.get_table_ctx();
        let func_ctx = ctx.get_function_context()?;
        let catalog = StoredColumnCatalog::build(&ctx, &metadata_ref, &expr, &func_ctx).await?;
        if catalog.is_empty() {
            return Ok(expr);
        }

        let outcome = {
            let metadata = metadata_ref.read();
            PlanRewriter::new(&metadata, &catalog, &func_ctx).rewrite(expr)?
        };

        metrics::inc_stored_column_rewrite_exact(outcome.exact_rewrites);
        metrics::inc_stored_column_rewrite_prefix(outcome.prefix_rewrites);
        if !outcome.rewritten_by_table.is_empty() {
            let mut md_write = metadata_ref.write();
            for (table_index, cols) in &outcome.rewritten_by_table {
                md_write.add_rewritten_stored_columns(*table_index, cols);
            }
        }
        Ok(outcome.expr)
    }
}
