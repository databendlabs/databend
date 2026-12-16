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

use std::cell::Cell;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use databend_common_exception::Result;

use crate::ColumnSet;
use crate::Symbol;
use crate::optimizer::Optimizer;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::Rule;
use crate::optimizer::optimizers::rule::RuleCommuteJoin;
use crate::optimizer::optimizers::rule::RuleFactory;
use crate::optimizer::optimizers::rule::RuleID;
use crate::optimizer::optimizers::rule::RulePtr;
use crate::optimizer::optimizers::rule::RuleTryApplyMaterializedView;
use crate::optimizer::optimizers::rule::TransformResult;
use crate::optimizer::pipeline::OptimizerTraceCollector;
use crate::plans::RelOperator;

/// Rules prepared once per run, in order, without the disabled ones.
/// `MaterializedView` and `CommuteJoin` carry per-node column context.
enum PreparedRule {
    Static(RulePtr),
    MaterializedView,
    CommuteJoin,
}

type PreparedRules = Vec<PreparedRule>;

/// Counters of one run, logged with the duration of the pass.
#[derive(Clone, Copy, Default)]
struct RunStats {
    /// Times a node was tried against the rules, revisits included.
    visits: u64,
    /// Times a rule matched a node and ran.
    matched: u64,
    /// Times a rule returned a result, which is almost always a rewrite.
    applied: u64,
}

/// State shared by every node of one run.
struct Run {
    rules: PreparedRules,
    mv_rules: PreparedRules,
    stats: Cell<RunStats>,
}

impl Run {
    fn count(&self, f: impl FnOnce(&mut RunStats)) {
        let mut stats = self.stats.get();
        f(&mut stats);
        self.stats.set(stats);
    }
}

/// Optimizer that recursively applies a set of transformation rules
#[derive(Clone)]
pub struct RecursiveRuleOptimizer {
    ctx: Arc<OptimizerContext>,
    rules: &'static [RuleID],
    trace_collector: Option<Arc<OptimizerTraceCollector>>,
    materialized_view_output_columns: Option<HashSet<Symbol>>,
    last_run_stats: Option<RunStats>,
}

impl RecursiveRuleOptimizer {
    fn materialized_view_child_output_columns(
        s_expr: &SExpr,
        output_columns: Option<&HashSet<Symbol>>,
    ) -> Result<Option<HashSet<Symbol>>> {
        let Some(output_columns) = output_columns else {
            return Ok(None);
        };
        let mut child_output_columns = output_columns.clone();
        match s_expr.plan() {
            RelOperator::Limit(_) => {}
            RelOperator::Sort(sort) => child_output_columns.extend(sort.used_columns()),
            RelOperator::TopN(top_n) => child_output_columns.extend(top_n.used_columns()),
            RelOperator::EvalScalar(eval)
                if matches!(
                    s_expr.child(0)?.plan(),
                    RelOperator::Sort(_) | RelOperator::TopN(_)
                ) =>
            {
                let child_columns = &s_expr.child(0)?.derive_relational_prop()?.output_columns;
                child_output_columns.retain(|column| child_columns.contains(column));
                for item in &eval.items {
                    if output_columns.contains(&item.index) {
                        child_output_columns.extend(item.scalar.used_columns());
                    }
                }
                return Ok(Some(child_output_columns));
            }
            _ => return Ok(None),
        }
        child_output_columns.extend(
            s_expr
                .child(0)?
                .derive_relational_prop()?
                .output_columns
                .iter()
                .copied(),
        );
        Ok(Some(child_output_columns))
    }

    pub fn new(ctx: Arc<OptimizerContext>, rules: &'static [RuleID]) -> Self {
        Self {
            ctx,
            rules,
            trace_collector: None,
            materialized_view_output_columns: None,
            last_run_stats: None,
        }
    }

    pub fn new_with_materialized_view_output_columns(
        ctx: Arc<OptimizerContext>,
        rules: &'static [RuleID],
        output_columns: Option<HashSet<Symbol>>,
    ) -> Self {
        Self {
            ctx,
            rules,
            trace_collector: None,
            materialized_view_output_columns: output_columns,
            last_run_stats: None,
        }
    }

    /// Run the optimizer on the given expression.
    #[recursive::recursive]
    pub fn optimize_sync(&self, s_expr: SExpr) -> Result<SExpr> {
        Ok(self.run(s_expr)?.0)
    }

    fn run(&self, s_expr: SExpr) -> Result<(SExpr, RunStats)> {
        let run = Run {
            rules: self.prepare_rules(self.rules)?,
            mv_rules: self.prepare_rules(&[RuleID::TryApplyMaterializedView])?,
            stats: Cell::default(),
        };
        let required_columns = if self.rules.contains(&RuleID::CommuteJoin) {
            self.ctx.get_output_columns()
        } else {
            None
        };
        let (s_expr, _) = self.optimize_expression(
            s_expr,
            &run,
            self.materialized_view_output_columns.as_ref(),
            required_columns.as_ref(),
        )?;
        Ok((s_expr, run.stats.get()))
    }

    fn prepare_rules(&self, rule_ids: &[RuleID]) -> Result<PreparedRules> {
        rule_ids
            .iter()
            .filter(|rule_id| !self.ctx.is_rule_disabled(**rule_id))
            .map(|rule_id| match rule_id {
                RuleID::TryApplyMaterializedView => Ok(PreparedRule::MaterializedView),
                RuleID::CommuteJoin => Ok(PreparedRule::CommuteJoin),
                _ => Ok(PreparedRule::Static(RuleFactory::create_rule(
                    *rule_id,
                    self.ctx.clone(),
                )?)),
            })
            .collect()
    }

    /// Returns the optimized expression and whether it changed. Unchanged nodes are kept
    /// as is, so their cached properties and statistics survive re-traversals.
    #[recursive::recursive]
    fn optimize_expression(
        &self,
        s_expr: SExpr,
        run: &Run,
        materialized_view_output_columns: Option<&HashSet<Symbol>>,
        required_columns: Option<&ColumnSet>,
    ) -> Result<(SExpr, bool)> {
        let mut current = s_expr;
        let mut changed = false;

        loop {
            run.count(|stats| stats.visits += 1);
            // Materialized-view substitution must inspect the largest query subtree before its
            // children. A bottom-up attempt at Filter's child treats predicate-only columns as
            // required outputs and cannot consume a predicate guaranteed by the MV definition.
            if self.rules.contains(&RuleID::TryApplyMaterializedView)
                && materialized_view_output_columns.is_some()
                && let Some(new_expr) = self.apply_transform_rules(
                    &current,
                    run,
                    &run.mv_rules,
                    materialized_view_output_columns,
                    required_columns,
                )?
            {
                current = new_expr;
                changed = true;
                continue;
            }

            let child_materialized_view_output_columns =
                Self::materialized_view_child_output_columns(
                    &current,
                    materialized_view_output_columns,
                )?;
            let child_required_columns = required_columns.map(|req| {
                current
                    .plan()
                    .derive_children_required_columns(current.children.len(), req)
            });
            let mut optimized_children = Vec::with_capacity(current.children.len());
            let mut children_changed = false;
            for (idx, expr) in std::mem::take(&mut current.children)
                .into_iter()
                .enumerate()
            {
                let child_req = child_required_columns.as_ref().and_then(|v| v.get(idx));
                let (optimized_child, child_changed) = self.optimize_expression(
                    Arc::unwrap_or_clone(expr),
                    run,
                    child_materialized_view_output_columns.as_ref(),
                    child_req,
                )?;
                children_changed |= child_changed;
                optimized_children.push(Arc::new(optimized_child));
            }

            if children_changed {
                current = current.replace_children(optimized_children);
                changed = true;
            } else {
                current.children = optimized_children;
            }

            match self.apply_transform_rules(
                &current,
                run,
                &run.rules,
                materialized_view_output_columns,
                required_columns,
            )? {
                Some(new_expr) => {
                    current = new_expr;
                    changed = true;
                }
                None => return Ok((current, changed)),
            }
        }
    }

    /// Trace rule execution, regardless of whether the rule had an effect
    fn trace_rule_execution(
        &self,
        rule_name: String,
        duration: Duration,
        before_expr: &SExpr,
        state: &TransformResult,
    ) -> Result<()> {
        if let Some(collector) = &self.trace_collector {
            let metadata_ref = self.ctx.get_metadata();
            let metadata = &metadata_ref.read();

            // Determine result expression and check for actual differences
            let result_expr = if !state.results().is_empty() {
                &state.results()[0]
            } else {
                before_expr
            };

            // Record the rule execution
            collector.trace_rule(
                rule_name,
                self.name(),
                duration,
                &before_expr.pretty_format(metadata, self.ctx.get_stat_context())?,
                &result_expr.pretty_format(metadata, self.ctx.get_stat_context())?,
            )?;
        }

        Ok(())
    }

    fn apply_transform_rules(
        &self,
        s_expr: &SExpr,
        run: &Run,
        rules: &PreparedRules,
        materialized_view_output_columns: Option<&HashSet<Symbol>>,
        required_columns: Option<&ColumnSet>,
    ) -> Result<Option<SExpr>> {
        let mut s_expr = s_expr.clone();
        // Evaluate once per call instead of once per rule.
        let trace_enabled = self.ctx.get_enable_trace() && self.trace_collector.is_some();

        for prepared in rules {
            let mv_rule;
            let commute_rule;
            let rule: &dyn Rule = match prepared {
                PreparedRule::Static(rule) => rule.as_ref(),
                PreparedRule::MaterializedView => {
                    if materialized_view_output_columns.is_none() {
                        continue;
                    }
                    mv_rule = RuleTryApplyMaterializedView::new_with_output_columns(
                        self.ctx.clone(),
                        materialized_view_output_columns.cloned(),
                    );
                    &mv_rule
                }
                PreparedRule::CommuteJoin => {
                    let max_mem = self
                        .ctx
                        .get_table_ctx()
                        .get_settings()
                        .get_max_memory_usage()
                        .unwrap_or(0);
                    commute_rule = RuleCommuteJoin::new_with_context(
                        self.ctx.get_stat_context().clone(),
                        required_columns.cloned(),
                        self.ctx.get_merge_target_table_index(),
                        max_mem,
                    );
                    &commute_rule
                }
            };
            // For tracing only
            let trace_state = trace_enabled.then(|| (Instant::now(), s_expr.clone()));

            // Core optimization logic - exactly as original
            let mut state = TransformResult::new();

            for (idx, matcher) in rule.matchers().iter().enumerate() {
                if matcher.matches(&s_expr) && !s_expr.applied_rule(&rule.id()) {
                    s_expr.set_applied_rule(&rule.id());
                    run.count(|stats| stats.matched += 1);
                    rule.apply_matcher(idx, &s_expr, &mut state)?;
                    if let Some(result) = state.results().first() {
                        let result = result.clone();
                        run.count(|stats| stats.applied += 1);

                        // For tracing only
                        if let Some((start_time, before_expr)) = &trace_state {
                            let duration = start_time.elapsed();
                            self.trace_rule_execution(rule.name(), duration, before_expr, &state)?;
                        }

                        return Ok(Some(result));
                    }

                    break;
                }
            }

            // For tracing only
            if let Some((start_time, before_expr)) = &trace_state {
                let duration = start_time.elapsed();
                self.trace_rule_execution(rule.name(), duration, before_expr, &state)?;
            }
        }

        Ok(None)
    }
}

#[async_trait::async_trait]
impl Optimizer for RecursiveRuleOptimizer {
    fn name(&self) -> String {
        let total = self.rules.len();
        let preview = if total <= 3 {
            self.rules
                .iter()
                .map(|rule_id| format!("{:?}", rule_id))
                .collect::<Vec<_>>()
                .join(",")
        } else {
            format!("{:?},{:?},...({})", self.rules[0], self.rules[1], total - 2)
        };
        format!("RecursiveRuleOptimizer[{}]", preview)
    }

    async fn optimize(&mut self, s_expr: SExpr) -> Result<SExpr> {
        self.last_run_stats = None;
        let (s_expr, stats) = self.run(s_expr)?;
        self.last_run_stats = Some(stats);
        Ok(s_expr)
    }

    fn stats(&self) -> Option<String> {
        let stats = self.last_run_stats?;
        Some(format!(
            "visits: {}, rules matched: {}, rules applied: {}",
            stats.visits, stats.matched, stats.applied
        ))
    }

    /// Set the trace collector for this optimizer
    fn set_trace_collector(&mut self, collector: Arc<OptimizerTraceCollector>) {
        self.trace_collector = Some(collector);
    }
}
