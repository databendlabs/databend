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

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::RemoteExpr;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::types::DataType;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_sql::BaseTableColumn;
use databend_common_sql::ColumnEntry;
use databend_common_sql::ColumnSet;
use databend_common_sql::ScalarExpr;
use databend_common_sql::Symbol;
use databend_common_sql::executor::physical_plans::AggregateFunctionDesc;
use databend_common_sql::executor::physical_plans::AggregateFunctionSignature;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::SortDesc;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::plans::Aggregate;
use databend_common_sql::plans::AggregateMode;
use databend_common_sql::plans::ConstantTableScan;
use databend_common_sql::plans::GroupingSets;
use databend_common_sql::plans::PhysicalAggregate;
use databend_common_sql::plans::PhysicalRelOperator;
use databend_common_sql::plans::ScalarItem;
use databend_common_storages_fuse::FuseTable;

use super::AggregateExpand;
use super::AggregatePartial;
use super::EvalScalar;
use super::Exchange;
use super::ExchangeSource;
use super::PhysicalPlanCast;
use super::TableScan;
use crate::physical_plans::explain::PlanStatsInfo;
use crate::physical_plans::format::AggregateFinalFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_aggregate_partial::aggregate_desc;
use crate::physical_plans::physical_aggregate_partial::aggregate_labels;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::physical_plans::physical_plan_builder::PhysicalPlanBuilder;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::processors::transforms::aggregator::AggregateInjector;
use crate::pipelines::processors::transforms::aggregator::DenseSumHint;
use crate::pipelines::processors::transforms::aggregator::DenseSumPlan;
use crate::pipelines::processors::transforms::aggregator::FinalSingleStateAggregator;
use crate::pipelines::processors::transforms::aggregator::HavingBound;
use crate::pipelines::processors::transforms::aggregator::build_dense_sum_pipeline;
use crate::pipelines::processors::transforms::aggregator::build_final_aggregates;
use crate::pipelines::processors::transforms::aggregator::scalar_to_exact_i128;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct AggregateFinal {
    meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub group_by: Vec<Symbol>,
    pub agg_funcs: Vec<AggregateFunctionDesc>,
    pub before_group_by_schema: DataSchemaRef,
    pub group_by_display: Vec<String>,

    // Only used for explain
    pub stat_info: Option<PlanStatsInfo>,
    /// The input comes through a global shuffle, which delivers each final aggregate its
    /// partition, rather than scattered on this node.
    pub global_shuffled: bool,

    /// Set when the output feeds a top N of `limit` rows ordered by these output columns.
    pub top_n: Option<(Vec<SortDesc>, usize)>,

    /// The consumer merges a group it receives more than once, so the final aggregate may
    /// output the groups aggregated so far instead of spilling them when it runs out of
    /// memory. See [`AggregateFinal::allow_duplicate_groups`].
    pub allow_duplicate_groups: bool,

    /// Exact column-range summary from a direct FUSE `TableScan` child (optionally tightened
    /// with an enclosing `HAVING` bound) for direct-address dense sum execution on one node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dense_sum_hint: Option<DenseSumHint>,
}

#[typetag::serde]
impl IPhysicalPlan for AggregateFinal {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    #[recursive::recursive]
    fn output_schema(&self) -> Result<DataSchemaRef> {
        let mut fields = Vec::with_capacity(self.agg_funcs.len() + self.group_by.len());
        for agg in self.agg_funcs.iter() {
            let data_type = agg.sig.return_type.clone();
            fields.push(DataField::new(&agg.output_column.to_string(), data_type));
        }
        for id in self.group_by.iter() {
            let data_type = self
                .before_group_by_schema
                .field_with_name(&id.to_string())?
                .data_type()
                .clone();
            fields.push(DataField::new(&id.to_string(), data_type));
        }
        Ok(DataSchemaRefExt::create(fields))
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(AggregateFinalFormatter::create(self))
    }

    fn get_desc(&self) -> Result<String> {
        Ok(aggregate_desc(&self.agg_funcs))
    }

    fn get_labels(&self) -> Result<HashMap<String, Vec<String>>> {
        Ok(aggregate_labels(&self.group_by_display, &self.agg_funcs))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);

        PhysicalPlan::new(AggregateFinal {
            input: children.remove(0),
            meta: self.meta.clone(),
            group_by: self.group_by.clone(),
            agg_funcs: self.agg_funcs.clone(),
            before_group_by_schema: self.before_group_by_schema.clone(),
            group_by_display: self.group_by_display.clone(),
            stat_info: self.stat_info.clone(),
            global_shuffled: self.global_shuffled,
            top_n: self.top_n.clone(),
            allow_duplicate_groups: self.allow_duplicate_groups,
            dense_sum_hint: self.dense_sum_hint,
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        if !self.input.is_distributed_plan()
            && builder.settings.get_enable_partitioned_count_distinct()?
            && let Some(count_distinct) = super::CountDistinct::try_create(self)
        {
            return count_distinct.build_pipeline(builder);
        }

        if let Some((scan_plan, dense_plan)) = self.try_create_dense_sum_plan(builder)? {
            scan_plan.build_pipeline(builder)?;
            return build_dense_sum_pipeline(&mut builder.main_pipeline, dense_plan);
        }

        let max_block_rows = builder.settings.get_max_block_size()? as usize;
        let max_block_bytes = builder.settings.get_max_block_bytes()? as usize;

        let mut params = PipelineBuilder::build_aggregator_params(
            &builder.ctx,
            self.before_group_by_schema.clone(),
            &self.group_by,
            &self.agg_funcs,
            max_block_rows,
            max_block_bytes,
        )?;
        if let Some((order_by, limit)) = &self.top_n {
            let schema = self.output_schema()?;
            let order_by = order_by
                .iter()
                .map(|desc| {
                    Ok(SortColumnDescription {
                        offset: schema.index_of(&desc.order_by.to_string())?,
                        asc: desc.asc,
                        nulls_first: desc.nulls_first,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            // Just created, so not shared yet.
            Arc::get_mut(&mut params).unwrap().top_n = Some((order_by, *limit));
        }
        if self.allow_duplicate_groups {
            Arc::get_mut(&mut params).unwrap().allow_duplicate_groups = true;
        }

        if params.group_columns.is_empty() {
            self.input.build_pipeline(builder)?;

            builder.main_pipeline.try_resize(1)?;
            builder.main_pipeline.add_transform(|input, output| {
                Ok(ProcessorPtr::create(
                    FinalSingleStateAggregator::try_create(input, output, &params)?,
                ))
            })?;

            return Ok(());
        }

        let old_inject = builder.exchange_injector.clone();

        if ExchangeSource::check_physical_plan(&self.input) {
            builder.exchange_injector = AggregateInjector::create(params.clone());
        }

        self.input.build_pipeline(builder)?;

        // For distributed plans, since we are unaware of the data size processed by other nodes,
        // we estimate the parallelism based on the worst-case scenario.
        let after_group_parallel = match self.input.is_distributed_plan() {
            true => builder.settings.get_max_threads()? as usize,
            false => builder.main_pipeline.output_len(),
        };

        builder.exchange_injector = old_inject;
        build_final_aggregates(
            &mut builder.main_pipeline,
            params.clone(),
            after_group_parallel,
            builder.ctx.clone(),
            self.global_shuffled,
        )
    }
}

impl AggregateFinal {
    /// Checks whether this local `AggregateFinal -> AggregatePartial -> TableScan` qualifies
    /// for direct-address dense sum execution and returns the scan plan and dense sum plan.
    fn try_create_dense_sum_plan(
        &self,
        builder: &PipelineBuilder,
    ) -> Result<Option<(PhysicalPlan, DenseSumPlan)>> {
        let Some(hint) = &self.dense_sum_hint else {
            return Ok(None);
        };
        if self.global_shuffled
            || self.allow_duplicate_groups
            || self.top_n.is_some()
            || self.input.is_distributed_plan()
            || builder.settings.get_force_aggregate_data_spill()?
        {
            return Ok(None);
        }
        let Some(partial) = AggregatePartial::from_physical_plan(&self.input) else {
            return Ok(None);
        };
        if partial.rank_limit.is_some()
            || !TableScan::check_physical_plan(&partial.input)
            || self.group_by.len() != 1
            || self.agg_funcs.len() != 1
            || partial.group_by != self.group_by
            || partial.agg_funcs.len() != 1
        {
            return Ok(None);
        }
        let agg = &self.agg_funcs[0];
        if !is_plain_sum(agg) {
            return Ok(None);
        }
        let schema = partial.input.output_schema()?;
        let Ok(key_index) = schema.index_of(&self.group_by[0].to_string()) else {
            return Ok(None);
        };
        let Ok(arg_index) = schema.index_of(&agg.arg_indices[0].to_string()) else {
            return Ok(None);
        };
        let key_type = schema.field(key_index).data_type();
        let arg_type = schema.field(arg_index).data_type();

        let max_threads = builder.settings.get_max_threads()?.max(1) as usize;
        let max_block_rows = builder.settings.get_max_block_size()?.max(1) as usize;
        let memory_budget = dense_sum_memory_budget(&builder.settings)?;

        let Some(plan) = DenseSumPlan::try_create(
            key_index,
            arg_index,
            key_type,
            arg_type,
            agg.sig.return_type.clone(),
            hint,
            memory_budget,
            max_threads,
            max_block_rows,
        ) else {
            return Ok(None);
        };
        Ok(Some((partial.input.clone(), plan)))
    }

    /// Tightens `dense_sum_hint.having` from an enclosing `Filter` whose direct child is this
    /// `AggregateFinal`. Returns the updated `PhysicalPlan` if attached, or `input` unchanged.
    pub(super) fn attach_having_predicates(
        input: PhysicalPlan,
        predicates: &[RemoteExpr],
    ) -> PhysicalPlan {
        let Some(agg_final) = AggregateFinal::from_physical_plan(&input) else {
            return input;
        };
        let Some(mut hint) = agg_final.dense_sum_hint else {
            return input;
        };
        let Some(agg) = agg_final.agg_funcs.first() else {
            return input;
        };
        let bound = HavingBound::from_predicates(predicates, 0, &agg.sig.return_type);
        if bound.is_unbounded() {
            return input;
        }
        hint.having.intersect(bound);
        let mut updated = agg_final.clone();
        updated.dense_sum_hint = Some(hint);
        PhysicalPlan::new(updated)
    }

    /// Let the final aggregate at the root of `plan`, below any row-wise operators and
    /// exchanges, output a group more than once rather than spill when it runs out of memory,
    /// see `AggregatorParams::allow_duplicate_groups`.
    ///
    /// Only for an aggregate whose every function writes an aggregate state, as the physical
    /// query of a materialized view does: the consumer of the states merges them per group
    /// anyway, so it is indifferent to how many rows a group is spread over. Returns whether such
    /// an aggregate was found.
    pub fn allow_duplicate_groups(plan: &mut PhysicalPlan) -> bool {
        if let Some(aggregate) = AggregateFinal::from_mut_physical_plan(plan) {
            let states_only = aggregate.agg_funcs.iter().all(|func| {
                matches!(
                    func.sig.return_type.remove_nullable(),
                    DataType::AggregateState(_)
                )
            });
            if !states_only || aggregate.top_n.is_some() {
                return false;
            }
            aggregate.allow_duplicate_groups = true;
            return true;
        }
        if EvalScalar::check_physical_plan(plan) || Exchange::check_physical_plan(plan) {
            return plan
                .children_mut()
                .next()
                .is_some_and(Self::allow_duplicate_groups);
        }
        false
    }
}

impl PhysicalPlanBuilder {
    pub async fn build_aggregate(
        &mut self,
        s_expr: &PExpr,
        physical: &PhysicalAggregate,
        mut required: ColumnSet,
        stat_info: PlanStatsInfo,
    ) -> Result<PhysicalPlan> {
        let mode = physical.mode;
        let agg = &physical.aggregate;
        // 1. Prune unused Columns.
        let mut used = vec![];
        for item in &agg.aggregate_functions {
            if required.contains(&item.index) {
                item.scalar.collect_used_columns(&mut required);
                used.push(item.clone());
            }
        }

        agg.group_items.iter().for_each(|i| {
            // If the group item comes from a complex expression, we only include the final
            // column index here. The used columns will be included in its EvalScalar child.
            required.insert(i.index);
        });

        // single key without aggregation
        if agg.group_items.is_empty() && used.is_empty() {
            let mut s =
                ConstantTableScan::new_empty_scan(DataSchemaRef::default(), ColumnSet::new());
            s.num_rows = 1;
            let expr = PExpr::create_leaf(s);
            return self.build(&expr, required).await;
        }

        let agg = Aggregate {
            group_items: agg.group_items.clone(),
            aggregate_functions: used,
            from_distinct: agg.from_distinct,
            rank_limit: agg.rank_limit.clone(),
            grouping_sets: agg.grouping_sets.clone(),
            adaptive_topk_count: agg.adaptive_topk_count,
        };

        // 2. Build physical plan.
        let input = self.build(s_expr.child(0)?, required).await?;
        let group_items = agg.group_items.iter().map(|v| v.index).collect::<Vec<_>>();
        let rank_limit = agg.rank_limit.map(|(item, limit)| {
            let desc = item
                .iter()
                .map(|v| SortDesc {
                    asc: v.asc,
                    nulls_first: v.nulls_first,
                    order_by: v.index,
                    display_name: self.metadata.read().column(v.index).name(),
                })
                .collect::<Vec<_>>();
            (desc, limit)
        });

        let result: PhysicalPlan = match mode {
            AggregateMode::Partial => {
                let group_by_display = agg
                    .group_items
                    .iter()
                    .map(|item| Ok(item.scalar.as_expr()?.sql_display()))
                    .collect::<Result<Vec<_>>>()?;

                let agg_funcs =
                    build_aggregate_function(&agg.aggregate_functions, &input.output_schema()?)?;

                let settings = self.ctx.get_settings();
                let mut group_by_shuffle_mode = settings.get_group_by_shuffle_mode()?;
                if let Some(grouping_sets) = &agg.grouping_sets {
                    group_by_shuffle_mode = "before_merge".to_string();
                    check_grouping_sets_inputs(&agg_funcs, &group_items, grouping_sets)?;
                }

                // Ranking the input rows needs the order to be by group keys only.
                let rank_limit = rank_limit
                    .filter(|(descs, _)| descs.iter().all(|d| group_items.contains(&d.order_by)));

                // Partial aggregates shuffle states and raw rows straight to the threads of the
                // final aggregates, see `AggregateScatter`: the partial aggregate moves below the
                // exchange of its input, a hash exchange becoming the global shuffle.
                let hoisted = match Exchange::from_physical_plan(&input) {
                    Some(exchange) if group_by_shuffle_mode == "before_merge" => {
                        let kind = match exchange.kind {
                            FragmentKind::Normal | FragmentKind::GlobalShuffle => {
                                FragmentKind::GlobalShuffle
                            }
                            ref kind => kind.clone(),
                        };
                        Some((exchange.input.clone(), kind))
                    }
                    _ => None,
                };
                let (partial_input, kind) = match hoisted {
                    Some((exchange_input, kind)) => (exchange_input, Some(kind)),
                    None => (input, None),
                };
                let (partial_input, rank_limit) = match agg.grouping_sets {
                    Some(grouping_sets) => {
                        let expand = PhysicalPlan::new(AggregateExpand {
                            input: partial_input,
                            grouping_sets,
                            group_bys: group_items.clone(),
                            stat_info: Some(stat_info.clone()),
                            meta: PhysicalPlanMeta::new("AggregateExpand"),
                        });
                        (expand, None)
                    }
                    None => (partial_input, rank_limit),
                };
                let aggregate_partial = AggregatePartial {
                    input: partial_input,
                    agg_funcs,
                    rank_limit,
                    group_by_display,
                    group_by: group_items,
                    stat_info: Some(stat_info),
                    meta: PhysicalPlanMeta::new("AggregatePartial"),
                };
                let Some(kind) = kind else {
                    return Ok(PhysicalPlan::new(aggregate_partial));
                };

                let keys = {
                    let schema = aggregate_partial.output_schema()?;
                    let end = schema.num_fields();
                    let start = end - aggregate_partial.group_by.len();
                    (start..end)
                        .map(|id| RemoteExpr::ColumnRef {
                            span: None,
                            id,
                            data_type: schema.field(id).data_type().clone(),
                            display_name: (id - start).to_string(),
                        })
                        .collect()
                };

                PhysicalPlan::new(Exchange {
                    keys,
                    kind,
                    ignore_exchange: false,
                    allow_adjust_parallelism: true,
                    meta: PhysicalPlanMeta::new("Exchange"),
                    input: PhysicalPlan::new(aggregate_partial),
                })
            }

            AggregateMode::Final => {
                // The partial aggregate is the input, or below the exchange of the input.
                let (partial, global_shuffled) = match Exchange::from_physical_plan(&input) {
                    Some(exchange) => (
                        AggregatePartial::from_physical_plan(&exchange.input),
                        exchange.kind == FragmentKind::GlobalShuffle,
                    ),
                    None => (AggregatePartial::from_physical_plan(&input), false),
                };
                let Some(partial) = partial else {
                    return Err(ErrorCode::Internal(format!(
                        "invalid input physical plan: {}",
                        input.get_name(),
                    )));
                };
                let group_by_display = partial.group_by_display.clone();
                let before_group_by_schema = partial.input.output_schema()?;

                let agg_funcs =
                    build_aggregate_function(&agg.aggregate_functions, &before_group_by_schema)?;

                let top_n = rank_limit.filter(|_| agg.grouping_sets.is_none());
                let is_non_distinct_single_sum = agg.grouping_sets.is_none()
                    && !agg.from_distinct
                    && group_items.len() == 1
                    && agg_funcs.len() == 1
                    && is_plain_sum(&agg_funcs[0])
                    && matches!(
                        agg.aggregate_functions.first().map(|item| &item.scalar),
                        Some(ScalarExpr::AggregateFunction(af)) if !af.distinct
                    );
                let dense_sum_hint = if !global_shuffled
                    && !input.is_distributed_plan()
                    && top_n.is_none()
                    && partial.rank_limit.is_none()
                    && is_non_distinct_single_sum
                {
                    self.collect_dense_sum_hint(
                        s_expr,
                        partial,
                        group_items[0],
                        agg_funcs[0].arg_indices[0],
                        &before_group_by_schema,
                    )
                    .await
                } else {
                    None
                };
                PhysicalPlan::new(AggregateFinal {
                    input,
                    agg_funcs,
                    group_by_display,
                    before_group_by_schema,
                    group_by: group_items,
                    stat_info: Some(stat_info),
                    meta: PhysicalPlanMeta::new("AggregateFinal"),
                    global_shuffled,
                    top_n,
                    allow_duplicate_groups: false,
                    dense_sum_hint,
                })
            }
        };

        if mode == AggregateMode::Final
            && let Some(info) = agg.adaptive_topk_count
            && !result.is_distributed_plan()
        {
            return Ok(PhysicalPlan::new(
                super::physical_adaptive_topk_count::AdaptiveTopKCount {
                    meta: PhysicalPlanMeta::new("AdaptiveTopKCount"),
                    fallback: result,
                    limit: info.limit,
                    likely_candidates: info.likely_candidates,
                },
            ));
        }
        Ok(result)
    }

    async fn collect_dense_sum_hint(
        &self,
        final_expr: &PExpr,
        partial: &AggregatePartial,
        key_sym: Symbol,
        arg_sym: Symbol,
        before_group_by_schema: &DataSchemaRef,
    ) -> Option<DenseSumHint> {
        let table_scan = TableScan::from_physical_plan(&partial.input)?;
        let partial_expr = final_expr.child(0).ok()?;
        if !matches!(partial_expr.plan(), PhysicalRelOperator::Aggregate(_)) {
            return None;
        }
        let scan_expr = partial_expr.child(0).ok()?;
        let PhysicalRelOperator::Scan(scan) = scan_expr.plan() else {
            return None;
        };
        if scan.change_type.is_some() || scan.update_stream_columns {
            return None;
        }

        let (table, key_col_name, arg_col_name) = {
            let meta = self.metadata.read();
            let ColumnEntry::BaseTableColumn(BaseTableColumn {
                table_index: k_tbl,
                column_name: k_name,
                path_indices: None,
                ..
            }) = meta.column(key_sym)
            else {
                return None;
            };
            let ColumnEntry::BaseTableColumn(BaseTableColumn {
                table_index: a_tbl,
                column_name: a_name,
                path_indices: None,
                ..
            }) = meta.column(arg_sym)
            else {
                return None;
            };
            if *k_tbl != scan.table_index || *a_tbl != scan.table_index {
                return None;
            }
            (
                meta.table(scan.table_index).table(),
                k_name.clone(),
                a_name.clone(),
            )
        };

        let fuse_table = FuseTable::try_from_table(table.as_ref()).ok()?;
        let snapshot = fuse_table.read_table_snapshot().await.ok()??;
        let table_schema = table.schema();
        let key_field = table_schema.field_with_name(&key_col_name).ok()?;
        let arg_field = table_schema.field_with_name(&arg_col_name).ok()?;
        if key_field.computed_expr().is_some() || arg_field.computed_expr().is_some() {
            return None;
        }

        let key_stat = snapshot.summary.col_stats.get(&key_field.column_id())?;
        let arg_stat = snapshot.summary.col_stats.get(&arg_field.column_id())?;
        if key_stat.null_count != 0 || arg_stat.null_count != 0 {
            return None;
        }

        let key_dt = before_group_by_schema
            .field_with_name(&key_sym.to_string())
            .ok()?
            .data_type();
        let arg_dt = before_group_by_schema
            .field_with_name(&arg_sym.to_string())
            .ok()?
            .data_type();

        let key_min = scalar_to_exact_i128(&key_stat.min, key_dt)?;
        let key_max = scalar_to_exact_i128(&key_stat.max, key_dt)?;
        let arg_min = scalar_to_exact_i128(&arg_stat.min, arg_dt)?;
        let arg_max = scalar_to_exact_i128(&arg_stat.max, arg_dt)?;

        let mut estimated_rows = if table_scan.source.statistics.read_rows > 0 {
            (table_scan.source.statistics.read_rows as u64).min(snapshot.summary.row_count)
        } else {
            snapshot.summary.row_count
        };
        if let Some(pd) = &table_scan.source.push_downs {
            if let Some(limit) = pd.limit {
                estimated_rows = estimated_rows.min(limit as u64);
            }
            if pd.filters.is_some()
                && let Some(stat) = &table_scan.stat_info
                && stat.estimated_rows.is_finite()
                && stat.estimated_rows >= 0.0
            {
                estimated_rows = estimated_rows.min(stat.estimated_rows.round() as u64);
            }
        }

        let estimated_groups = scan
            .statistics
            .column_stats
            .get(&key_sym)
            .and_then(|opt| opt.as_ref())
            .and_then(|stat| stat.basic.ndv().expected)
            .map(|ndv| ndv.round().max(0.0) as u64);

        Some(DenseSumHint {
            key_min,
            key_max,
            arg_min,
            arg_max,
            estimated_rows,
            estimated_groups,
            having: HavingBound::unbounded(),
        })
    }
}

fn is_plain_sum(func: &AggregateFunctionDesc) -> bool {
    func.sig.name.eq_ignore_ascii_case("sum")
        && func.sig.udaf.is_none()
        && func.sig.params.is_empty()
        && func.sig.order_by.is_empty()
        && func.sig.args.len() == 1
        && func.arg_indices.len() == 1
}

fn dense_sum_memory_budget(settings: &databend_common_settings::Settings) -> Result<usize> {
    let mut limit = usize::MAX;
    let max_memory_usage = settings.get_max_memory_usage()? as usize;
    let max_memory_ratio = settings.get_aggregate_spilling_memory_ratio()?;
    if max_memory_usage != 0 && max_memory_ratio != 0 {
        let ratio = (max_memory_ratio as f64 / 100.0).min(1.0);
        limit = limit.min((max_memory_usage as f64 * ratio) as usize);
    }
    let max_query_memory_usage = settings.get_max_query_memory_usage()? as usize;
    if max_query_memory_usage != 0 {
        limit = limit.min(max_query_memory_usage);
    }
    Ok(if limit == usize::MAX {
        usize::MAX
    } else {
        limit / 2
    })
}

/// `AggregateExpand` injects NULLs into rolled-up grouping keys, so aggregate
/// arguments and ORDER BY keys must not read them. The binder gives every
/// grouping-set key its own nullable symbol, separate from the input symbols
/// that aggregates read; reject any plan that breaks that invariant instead of
/// aggregating the injected NULLs.
fn check_grouping_sets_inputs(
    agg_funcs: &[AggregateFunctionDesc],
    group_items: &[Symbol],
    grouping_sets: &GroupingSets,
) -> Result<()> {
    for func in agg_funcs {
        let inputs = func
            .arg_indices
            .iter()
            .chain(func.sig.order_by.iter().map(|item| &item.index));
        for index in inputs {
            let is_injected = *index == grouping_sets.grouping_id_index
                || (group_items.contains(index) && grouping_sets.is_rolled_up(*index));
            if is_injected {
                return Err(ErrorCode::Internal(format!(
                    "aggregate function {} reads grouping-set key {index}, which contains injected NULLs",
                    func.display
                )));
            }
        }
    }
    Ok(())
}

fn build_aggregate_function(
    agg_functions: &[ScalarItem],
    input_schema: &DataSchemaRef,
) -> Result<Vec<AggregateFunctionDesc>> {
    agg_functions
        .iter()
        .map(|v| match &v.scalar {
            ScalarExpr::AggregateFunction(agg) => {
                let arg_indices = agg
                    .args
                    .iter()
                    .map(|arg| {
                        if let ScalarExpr::BoundColumnRef(col) = arg {
                            Ok(col.column.index)
                        } else {
                            Err(ErrorCode::Internal(
                                "Aggregate function argument must be a BoundColumnRef".to_string(),
                            ))
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                let args = arg_indices
                    .iter()
                    .map(|i| {
                        Ok(input_schema
                            .field_with_name(&i.to_string())?
                            .data_type()
                            .clone())
                    })
                    .collect::<Result<_>>()?;
                Ok(AggregateFunctionDesc {
                    sig: AggregateFunctionSignature {
                        name: agg.func_name.clone(),
                        udaf: None,
                        return_type: *agg.return_type.clone(),
                        args,
                        params: agg.params.clone(),
                        order_by: agg.bound_order_by()?,
                    },
                    output_column: v.index,
                    arg_indices,
                    display: v.scalar.as_expr()?.sql_display(),
                })
            }
            ScalarExpr::UDAFCall(udaf) => {
                let arg_indices = udaf
                    .arguments
                    .iter()
                    .map(|arg| {
                        if let ScalarExpr::BoundColumnRef(col) = arg {
                            Ok(col.column.index)
                        } else {
                            Err(ErrorCode::Internal(
                                "Aggregate function argument must be a BoundColumnRef".to_string(),
                            ))
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                let args = arg_indices
                    .iter()
                    .map(|i| {
                        Ok(input_schema
                            .field_with_name(&i.to_string())?
                            .data_type()
                            .clone())
                    })
                    .collect::<Result<_>>()?;

                Ok(AggregateFunctionDesc {
                    sig: AggregateFunctionSignature {
                        name: udaf.name.clone(),
                        udaf: Some((udaf.udf_type.clone(), udaf.state_fields.clone())),
                        return_type: *udaf.return_type.clone(),
                        args,
                        params: vec![],
                        order_by: vec![],
                    },
                    output_column: v.index,
                    arg_indices,
                    display: v.scalar.as_expr()?.sql_display(),
                })
            }
            _ => Err(ErrorCode::Internal(
                "Expected aggregate function".to_string(),
            )),
        })
        .collect::<Result<_>>()
}
