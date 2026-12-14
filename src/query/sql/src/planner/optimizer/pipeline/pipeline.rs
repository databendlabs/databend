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
use std::time::Duration;
use std::time::Instant;

use databend_common_exception::Result;
use log::info;

use super::common::contains_local_table_scan;
use super::common::contains_warehouse_table_scan;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::SExpr;
use crate::optimizer::pipeline::OptimizerTraceCollector;

/// Sequential logical rewrite passes over SExpr. Physical planning runs separately.
pub struct OptimizerPipeline {
    /// The optimizer context
    opt_ctx: Arc<OptimizerContext>,
    /// The sequence of optimizers to be applied
    optimizers: Vec<Box<dyn Optimizer>>,
    /// The trace collector for generating reports
    trace_collector: Arc<OptimizerTraceCollector>,

    s_expr: SExpr,
}

impl OptimizerPipeline {
    /// Create a new optimizer pipeline
    pub async fn new(opt_ctx: Arc<OptimizerContext>, s_expr: SExpr) -> Result<Self> {
        configure_distributed_optimization(&opt_ctx, &s_expr).await?;
        Ok(Self {
            opt_ctx,
            optimizers: Vec::new(),
            trace_collector: Arc::new(OptimizerTraceCollector::new()),
            s_expr,
        })
    }

    /// Add an optimizer to the pipeline
    #[allow(clippy::should_implement_trait)]
    pub fn add<T: Optimizer + 'static>(mut self, optimizer: T) -> Self {
        // Get the optimizer name directly from the optimizer instance
        let optimizer_name = optimizer.name();

        // Check if this optimizer should be skipped using is_optimizer_disabled
        if self.opt_ctx.is_optimizer_disabled(&optimizer_name) {
            return self;
        }

        self.optimizers.push(Box::new(optimizer));
        self
    }

    /// Add an optimizer to the pipeline conditionally
    pub fn add_if<T: Optimizer + 'static>(self, condition: bool, optimizer: T) -> Self {
        if condition { self.add(optimizer) } else { self }
    }

    /// Execute the logical passes on the stored input expression
    pub async fn execute(&mut self) -> Result<SExpr> {
        // Then apply all optimizers in sequence
        let mut current_expr = self.s_expr.clone();
        let total_optimizers = self.optimizers.len();
        let trace_collector = self.get_trace_collector();
        let pipeline_start = Instant::now();
        let mut durations = Vec::with_capacity(total_optimizers);

        #[cfg(debug_assertions)]
        {
            current_expr.validate_types(&self.opt_ctx.get_metadata())?;
            current_expr.validate_column_scope(&self.opt_ctx.get_metadata())?;
        }

        for (idx, optimizer) in self.optimizers.iter_mut().enumerate() {
            let enable_trace = self.opt_ctx.get_enable_trace();
            // Set trace collector
            if enable_trace {
                optimizer.set_trace_collector(trace_collector.clone());
            }

            // Save the expression before optimization
            let before_expr = enable_trace.then(|| current_expr.clone());

            // Measure execution time
            let start_time = Instant::now();

            // Apply the optimizer
            current_expr = optimizer.optimize(current_expr).await?;

            #[cfg(debug_assertions)]
            {
                current_expr.validate_types(&self.opt_ctx.get_metadata())?;
                current_expr
                    .validate_column_scope(&self.opt_ctx.get_metadata())
                    .map_err(|e| {
                        e.add_message_back(format!(" (after optimizer `{}`)", optimizer.name()))
                    })?;
            }

            // Calculate duration
            let duration = start_time.elapsed();
            durations.push(duration);

            // Only trace if tracing is enabled
            if let Some(before_expr) = before_expr {
                let metadata_ref = self.opt_ctx.get_metadata();
                let metadata = metadata_ref.read();
                self.trace_collector.trace_optimizer(
                    optimizer.name(),
                    idx,
                    total_optimizers,
                    duration,
                    &before_expr.pretty_format(&metadata, self.opt_ctx.get_stat_context())?,
                    &current_expr.pretty_format(&metadata, self.opt_ctx.get_stat_context())?,
                )?;
            }
        }

        self.log_durations(pipeline_start.elapsed(), &durations);

        // Generate and log the report only if tracing is enabled
        if self.opt_ctx.get_enable_trace() {
            self.trace_collector.log_report();
            info!(
                "Final s_expr:\n {}",
                current_expr.pretty_format(
                    &self.opt_ctx.get_metadata().read(),
                    self.opt_ctx.get_stat_context(),
                )?
            );
        }

        Ok(current_expr)
    }

    /// Logs the total duration and the slowest passes, with the counters they report.
    fn log_durations(&self, total: Duration, durations: &[Duration]) {
        if !log::log_enabled!(log::Level::Info) {
            return;
        }
        const SLOWEST: usize = 5;
        let mut order = (0..durations.len()).collect::<Vec<_>>();
        order.sort_by(|a, b| durations[*b].cmp(&durations[*a]));
        let mut slowest = order
            .iter()
            .take(SLOWEST)
            .map(|idx| {
                let optimizer = &self.optimizers[*idx];
                let mut pass = format!("#{idx} {} {:?}", optimizer.name(), durations[*idx]);
                if let Some(stats) = optimizer.stats() {
                    pass.push_str(&format!(" ({stats})"));
                }
                pass
            })
            .collect::<Vec<_>>();
        if order.len() > SLOWEST {
            let others = order[SLOWEST..]
                .iter()
                .map(|idx| durations[*idx])
                .sum::<Duration>();
            slowest.push(format!("{} others {others:?}", order.len() - SLOWEST));
        }
        info!(
            "[SQL-OPTIMIZER] Logical passes completed, elapsed: {total:?}, slowest: {}",
            slowest.join("; ")
        );
    }

    /// Number of enabled passes, used to continue trace ordering in physical planning.
    pub fn num_optimizers(&self) -> usize {
        self.optimizers.len()
    }

    /// Get the trace collector
    pub fn get_trace_collector(&self) -> Arc<OptimizerTraceCollector> {
        self.trace_collector.clone()
    }
}

/// Shared input configuration, independent of logical pipeline execution.
pub(crate) async fn configure_distributed_optimization(
    opt_ctx: &Arc<OptimizerContext>,
    s_expr: &SExpr,
) -> Result<()> {
    let metadata = opt_ctx.get_metadata();
    if contains_local_table_scan(s_expr, &metadata) {
        opt_ctx.set_enable_distributed_optimization(false);
        info!("Disable distributed optimization due to local table scan.");
    } else if contains_warehouse_table_scan(s_expr, &metadata) {
        let warehouse = opt_ctx.get_table_ctx().get_warehouse_cluster().await?;
        if !warehouse.is_empty() {
            opt_ctx.set_enable_distributed_optimization(true);
            info!("Enable distributed optimization due to warehouse table scan.");
        }
    }
    Ok(())
}
