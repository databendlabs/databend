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

use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Deref;
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::FunctionContext;
use databend_common_settings::Settings;
use educe::Educe;
use parking_lot::RwLock;

use crate::ColumnSet;
use crate::IndexType;
use crate::Metadata;
use crate::MetadataRef;
use crate::optimizer::ir::StatContext;
use crate::optimizer::optimizers::rule::RuleID;
use crate::planner::QueryExecutor;

#[derive(Educe)]
#[educe(Debug)]
pub struct OptimizerContext {
    #[educe(Debug(ignore))]
    table_ctx: Arc<dyn TableContext>,
    metadata: MetadataRef,
    /// Values computed with it may enter the plan, so non-deterministic evaluations are
    /// recorded for the planner cache.
    function_context: FunctionContext,
    /// Used only for estimates, so its evaluations are not recorded.
    stat_context: StatContext,

    // Optimizer configurations
    enable_distributed_optimization: RwLock<bool>,
    force_local_execution: RwLock<bool>,
    enable_join_reorder: RwLock<bool>,
    enable_dphyp: RwLock<bool>,
    max_push_down_limit: RwLock<usize>,
    enable_top_n: RwLock<bool>,
    enable_aggregate_final_top_n: RwLock<bool>,
    skip_list: HashSet<String>,
    grouping_sets_to_union: bool,

    #[educe(Debug(ignore))]
    sample_executor: RwLock<Option<Arc<dyn QueryExecutor>>>,

    // Optimizer state flags
    #[educe(Debug(ignore))]
    flags: RwLock<HashMap<String, bool>>,

    // Enable optimizer tracing
    #[educe(Debug(ignore))]
    enable_trace: RwLock<bool>,

    // Authoritative query/mutation root output columns for top-down required-column estimation.
    #[educe(Debug(ignore))]
    output_columns: RwLock<Option<ColumnSet>>,

    // Target table index of a `MERGE INTO` whose source is the preserved side (`Right`/`RightAnti`),
    // so join-commutation rules keep `source` as build when its linear-width memory fits in budget.
    #[educe(Debug(ignore))]
    merge_target_table_index: RwLock<Option<IndexType>>,
}

impl OptimizerContext {
    pub fn new(
        table_ctx: Arc<dyn TableContext>,
        metadata: MetadataRef,
        function_context: FunctionContext,
    ) -> Arc<Self> {
        let settings = table_ctx.get_settings();
        let grouping_sets_to_union = settings.get_grouping_sets_to_union().unwrap_or_default();

        let skip_list = match settings.get_optimizer_skip_list() {
            Ok(skip_list_str) if !skip_list_str.is_empty() => skip_list_str
                .split(',')
                .map(|item| item.trim().to_lowercase())
                .collect::<HashSet<_>>(),
            _ => HashSet::new(),
        };

        Arc::new(Self {
            table_ctx,
            metadata,
            stat_context: StatContext::new(function_context.clone(), &settings),
            function_context,

            enable_distributed_optimization: RwLock::new(false),
            force_local_execution: RwLock::new(false),
            enable_join_reorder: RwLock::new(true),
            enable_dphyp: RwLock::new(true),
            max_push_down_limit: RwLock::new(10000),
            enable_top_n: RwLock::new(false),
            enable_aggregate_final_top_n: RwLock::new(false),
            sample_executor: RwLock::new(None),
            skip_list,
            grouping_sets_to_union,
            flags: RwLock::new(HashMap::new()),
            enable_trace: RwLock::new(false),
            output_columns: RwLock::new(None),
            merge_target_table_index: RwLock::new(None),
        })
    }

    pub fn with_settings(self: Arc<Self>, settings: &Settings) -> Result<Arc<Self>> {
        self.set_enable_join_reorder(unsafe { !settings.get_disable_join_reorder()? });
        *self.enable_dphyp.write() = settings.get_enable_dphyp()?;
        *self.max_push_down_limit.write() = settings.get_max_push_down_limit()?;
        *self.enable_top_n.write() = settings.get_enable_top_n()?;
        *self.enable_aggregate_final_top_n.write() = settings.get_enable_aggregate_final_top_n()?;
        *self.enable_trace.write() = settings.get_enable_optimizer_trace()?;

        Ok(self)
    }

    pub fn get_table_ctx(&self) -> Arc<dyn TableContext> {
        self.table_ctx.clone()
    }

    pub fn get_metadata(&self) -> MetadataRef {
        self.metadata.clone()
    }

    pub fn metadata_read(&self) -> impl Deref<Target = Metadata> {
        self.metadata.read()
    }

    pub fn get_stat_context(&self) -> &StatContext {
        &self.stat_context
    }

    pub fn get_function_context(&self) -> &FunctionContext {
        &self.function_context
    }

    pub fn set_enable_distributed_optimization(self: &Arc<Self>, enable: bool) -> &Arc<Self> {
        *self.enable_distributed_optimization.write() = enable;
        self
    }

    pub fn get_enable_distributed_optimization(&self) -> bool {
        *self.enable_distributed_optimization.read() && !*self.force_local_execution.read()
    }

    /// Force the query to remain in one local execution graph.
    ///
    /// Unlike `Distribution::Serial`, this prevents distributed fragments from
    /// being created below a serial operator. The decision is sticky for the
    /// lifetime of this optimizer context.
    pub fn set_force_local_execution(self: &Arc<Self>) -> &Arc<Self> {
        *self.force_local_execution.write() = true;
        self
    }

    fn set_enable_join_reorder(self: &Arc<Self>, enable: bool) -> &Arc<Self> {
        *self.enable_join_reorder.write() = enable;
        self
    }

    pub fn get_enable_join_reorder(&self) -> bool {
        *self.enable_join_reorder.read()
    }

    pub fn get_enable_dphyp(&self) -> bool {
        *self.enable_dphyp.read()
    }

    pub fn set_sample_executor(
        self: &Arc<Self>,
        sample_executor: Option<Arc<dyn QueryExecutor>>,
    ) -> &Arc<Self> {
        *self.sample_executor.write() = sample_executor;
        self
    }

    pub fn get_sample_executor(&self) -> Option<Arc<dyn QueryExecutor>> {
        self.sample_executor.read().clone()
    }

    pub fn get_max_push_down_limit(&self) -> usize {
        *self.max_push_down_limit.read()
    }

    pub fn get_enable_top_n(&self) -> bool {
        *self.enable_top_n.read()
    }

    pub fn get_enable_aggregate_final_top_n(&self) -> bool {
        *self.enable_aggregate_final_top_n.read()
    }

    pub fn set_flag(self: &Arc<Self>, name: &str, value: bool) -> &Arc<Self> {
        let mut flags = self.flags.write();
        flags.insert(name.to_string(), value);
        self
    }

    pub fn get_flag(&self, name: &str) -> bool {
        let flags = self.flags.read();
        *flags.get(name).unwrap_or(&false)
    }

    pub fn get_enable_trace(&self) -> bool {
        *self.enable_trace.read()
    }

    pub fn set_output_columns(&self, output_columns: Option<ColumnSet>) {
        *self.output_columns.write() = output_columns;
    }

    pub fn get_output_columns(&self) -> Option<ColumnSet> {
        self.output_columns.read().clone()
    }

    pub fn set_merge_target_table_index(&self, target_table_index: Option<IndexType>) {
        *self.merge_target_table_index.write() = target_table_index;
    }

    pub fn get_merge_target_table_index(&self) -> Option<IndexType> {
        *self.merge_target_table_index.read()
    }

    /// Check if a rule is disabled. Equivalent to `is_optimizer_disabled(&rule_id.to_string())`,
    /// but avoids formatting the rule name when the skip list is empty.
    pub fn is_rule_disabled(&self, rule_id: RuleID) -> bool {
        if !self.grouping_sets_to_union
            && matches!(
                rule_id,
                RuleID::GroupingSetsToUnion | RuleID::HierarchicalGroupingSetsToUnion
            )
        {
            return true;
        }

        if self.skip_list.is_empty() {
            return false;
        }

        self.is_optimizer_disabled(&rule_id.to_string())
    }

    /// Check if an optimizer or rule is disabled based on optimizer_skip_list setting
    pub fn is_optimizer_disabled(&self, name: &str) -> bool {
        if !self.grouping_sets_to_union
            && (name == RuleID::GroupingSetsToUnion.to_string()
                || name == RuleID::HierarchicalGroupingSetsToUnion.to_string())
        {
            return true;
        }

        if self.skip_list.is_empty() {
            return false;
        }

        self.skip_list.contains(&name.to_lowercase())
    }
}
