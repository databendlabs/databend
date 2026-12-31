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

use databend_common_catalog::runtime_filter_info::RuntimeTopNBoundary;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::HashTableConfig;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
use databend_common_expression::partial_table_bytes;
use databend_common_expression::types::DataType;
use databend_common_functions::aggregates::AGGR_REGISTRY;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::sorts::TransformRankLimitSort;
use databend_common_sql::Symbol;
use databend_common_sql::executor::physical_plans::AggregateFunctionDesc;
use databend_common_sql::executor::physical_plans::SortDesc;
use itertools::Itertools;

use crate::physical_plans::explain::PlanStatsInfo;
use crate::physical_plans::format::AggregatePartialFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::physical_plans::runtime_scan_filter::register_runtime_top_n_filter;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::processors::transforms::aggregator::AggregateInjector;
use crate::pipelines::processors::transforms::aggregator::MetadataAggPlan;
use crate::pipelines::processors::transforms::aggregator::PartialSingleStateAggregator;
use crate::pipelines::processors::transforms::aggregator::TransformPartialAggregate;
use crate::pipelines::processors::transforms::aggregator::parse_partial_aggregate_mode;
use crate::sessions::TableContextCluster;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct AggregatePartial {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub group_by: Vec<Symbol>,
    pub agg_funcs: Vec<AggregateFunctionDesc>,
    pub group_by_display: Vec<String>,

    // Order by keys if keys are subset of group by key, then we can use rank to filter data in previous
    pub rank_limit: Option<(Vec<SortDesc>, usize)>,
    // Only used for explain
    pub stat_info: Option<PlanStatsInfo>,
}

#[typetag::serde]
impl IPhysicalPlan for AggregatePartial {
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
        let input_schema = self.input.output_schema()?;

        let mut fields = Vec::with_capacity(self.agg_funcs.len() + self.group_by.len());
        let registry = &*AGGR_REGISTRY;

        for desc in &self.agg_funcs {
            let name = desc.output_column.to_string();

            if desc.sig.udaf.is_some() {
                fields.push(DataField::new(
                    &name,
                    DataType::Tuple(vec![DataType::Binary]),
                ));
                continue;
            }

            let func = registry.resolve(RawAggregateCall {
                name: &desc.sig.name,
                params: &desc.sig.params,
                args_type: &desc.sig.args,
                distinct: false,
                order_by: &desc.sig.order_by,
            })?;

            fields.push(DataField::new(&name, func.state().data_type()))
        }

        for (idx, field) in self.group_by.iter().zip(
            self.group_by
                .iter()
                .map(|index| input_schema.field_with_name(&index.to_string())),
        ) {
            fields.push(DataField::new(&idx.to_string(), field?.data_type().clone()));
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
        Ok(AggregatePartialFormatter::create(self))
    }

    fn get_desc(&self) -> Result<String> {
        Ok(aggregate_desc(&self.agg_funcs))
    }

    fn get_labels(&self) -> Result<HashMap<String, Vec<String>>> {
        Ok(aggregate_labels(&self.group_by_display, &self.agg_funcs))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);

        PhysicalPlan::new(AggregatePartial {
            input: children.remove(0),
            meta: self.meta.clone(),
            group_by: self.group_by.clone(),
            agg_funcs: self.agg_funcs.clone(),
            group_by_display: self.group_by_display.clone(),
            rank_limit: self.rank_limit.clone(),
            stat_info: self.stat_info.clone(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        if self.group_by.is_empty()
            && let Some(metadata_agg) = MetadataAggPlan::try_create(self)
        {
            let max_block_rows = builder.settings.get_max_block_size()? as usize;
            let max_block_bytes = builder.settings.get_max_block_bytes()? as usize;
            let params = PipelineBuilder::build_aggregator_params(
                &builder.ctx,
                self.input.output_schema()?,
                &self.group_by,
                &self.agg_funcs,
                max_block_rows,
                max_block_bytes,
            )?;
            if metadata_agg.try_build_pipeline(builder, params)? {
                return Ok(());
            }
        }

        let runtime_top_n_filter = self.rank_limit.as_ref().and_then(|(order_by, limit)| {
            // The scans prune by the first sort key, see `TransformRankLimitSort`.
            let desc = order_by.first()?;
            if !self.group_by.contains(&desc.order_by) {
                return None;
            }
            register_runtime_top_n_filter(&builder.ctx, &self.input, order_by, *limit)
        });

        self.input.build_pipeline(builder)?;

        let max_block_rows = builder.settings.get_max_block_size()? as usize;
        let max_block_bytes = builder.settings.get_max_block_bytes()? as usize;

        let params = PipelineBuilder::build_aggregator_params(
            &builder.ctx,
            self.input.output_schema()?,
            &self.group_by,
            &self.agg_funcs,
            max_block_rows,
            max_block_bytes,
        )?;

        if params.group_columns.is_empty() {
            return builder.main_pipeline.try_add_accumulating_transformer(|| {
                PartialSingleStateAggregator::try_new(&params)
            });
        }

        let schema_before_group_by = params.input_schema.clone();

        let partial_mode =
            parse_partial_aggregate_mode(&builder.settings.get_partial_aggregate_mode()?)?;
        let max_table_bytes = partial_table_bytes(
            builder.settings.get_max_memory_usage()? as usize,
            builder.main_pipeline.output_len(),
        );
        // On one node the states are scattered by group hash among the `max_threads` final
        // aggregates (see `build_final_aggregates`): split the partial tables the same way, so
        // that each partition is handed over without copying its rows. A cluster scatters among
        // the final aggregates of all nodes and copies the rows anyway, so routing would only
        // cost.
        let mut partial_agg_config = HashTableConfig::partial_aggregate();
        if builder.ctx.get_cluster().is_empty() {
            partial_agg_config =
                partial_agg_config.with_route_partitions(builder.settings.get_max_threads()?);
        }

        // For rank limit, we can filter data using sort with rank before partial.
        if let Some((sort_desc, limit)) =
            self.resolve_rank_limit_descriptions(&schema_before_group_by)
        {
            // Share the boundary between the streams even when no scan prunes by it.
            let boundary = runtime_top_n_filter.unwrap_or_else(|| {
                Arc::new(RuntimeTopNBoundary::new(
                    sort_desc[0].asc,
                    sort_desc[0].nulls_first,
                ))
            });
            builder.main_pipeline.add_accumulating_transformer(|| {
                TransformRankLimitSort::new(
                    limit,
                    sort_desc.clone(),
                    max_block_rows,
                    boundary.clone(),
                )
            });
        }

        builder.main_pipeline.add_transform(|input, output| {
            Ok(ProcessorPtr::create(TransformPartialAggregate::try_create(
                builder.ctx.clone(),
                input,
                output,
                params.clone(),
                partial_agg_config.clone(),
                partial_mode,
                max_table_bytes,
            )?))
        })?;

        builder.exchange_injector = AggregateInjector::create(params.clone());
        Ok(())
    }
}

impl AggregatePartial {
    fn resolve_rank_limit_descriptions(
        &self,
        schema_before_group_by: &DataSchemaRef,
    ) -> Option<(Arc<[SortColumnDescription]>, usize)> {
        let (sort_descs, limit) = self.rank_limit.as_ref()?;
        let mut resolved = Vec::with_capacity(sort_descs.len());
        for desc in sort_descs {
            let field_name = desc.order_by.to_string();
            let offset = match schema_before_group_by.index_of(&field_name) {
                Ok(offset) => offset,
                Err(_) => {
                    return None;
                }
            };
            resolved.push(SortColumnDescription {
                offset,
                asc: desc.asc,
                nulls_first: desc.nulls_first,
            });
        }
        Some((resolved.into(), *limit))
    }
}

/// The description of a partial or final aggregate in a profile.
pub(crate) fn aggregate_desc(agg_funcs: &[AggregateFunctionDesc]) -> String {
    agg_funcs.iter().map(|x| x.display.clone()).join(", ")
}

/// The labels of a partial or final aggregate in a profile.
pub(crate) fn aggregate_labels(
    group_by_display: &[String],
    agg_funcs: &[AggregateFunctionDesc],
) -> HashMap<String, Vec<String>> {
    let mut labels = HashMap::with_capacity(2);
    if !group_by_display.is_empty() {
        labels.insert(String::from("Grouping keys"), group_by_display.to_vec());
    }
    if !agg_funcs.is_empty() {
        labels.insert(
            String::from("Aggregate Functions"),
            agg_funcs.iter().map(|x| x.display.clone()).collect(),
        );
    }
    labels
}
