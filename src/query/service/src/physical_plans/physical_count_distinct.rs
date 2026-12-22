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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::Symbol;
use databend_common_sql::executor::physical_plans::AggregateFunctionDesc;

use super::AggregateExpand;
use super::AggregateFinal;
use super::AggregatePartial;
use super::ExchangeSource;
use super::IPhysicalPlan;
use super::PhysicalPlanCast;
use crate::clusters::ClusterHelper;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::processors::transforms::aggregator::AggregateInjector;
use crate::pipelines::processors::transforms::aggregator::CountDistinctOutput;
use crate::pipelines::processors::transforms::aggregator::CountDistinctPipeline;
use crate::pipelines::processors::transforms::aggregator::CountDistinctStatesInjector;
use crate::pipelines::processors::transforms::aggregator::GroupLayout;
use crate::pipelines::processors::transforms::aggregator::UnpackCountDistinctShuffle;
use crate::pipelines::processors::transforms::aggregator::WrapCountDistinctStates;
use crate::pipelines::processors::transforms::aggregator::build_count_distinct_pipeline;
use crate::pipelines::processors::transforms::aggregator::count_distinct_hashes_key;
use crate::pipelines::processors::transforms::aggregator::count_distinct_key_bits;
use crate::sessions::TableContextCluster;

/// The estimated groups up to which [`CountDistinct`] counts per group.
const MAX_GROUPS: f64 = 2_000_000.0;

fn is_plain(func: &AggregateFunctionDesc, name: &str) -> bool {
    func.sig.name.eq_ignore_ascii_case(name)
        && func.sig.udaf.is_none()
        && func.sig.params.is_empty()
        && func.sig.order_by.is_empty()
        && func.sig.return_type == DataType::Number(NumberDataType::UInt64)
}

struct MatchedKeyLayout {
    key: Symbol,
    key_type: DataType,
    hashed_key: bool,
}

fn match_key_and_group_layout(
    schema: &DataSchemaRef,
    group_by: &[Symbol],
    inner_group_by: &[Symbol],
    estimated_groups: Option<f64>,
) -> Option<MatchedKeyLayout> {
    // The inner group keys are `g` and one more, the counted key.
    let mut keys = inner_group_by.iter().filter(|key| !group_by.contains(key));
    let (Some(&key), None) = (keys.next(), keys.next()) else {
        return None;
    };
    if inner_group_by.len() != group_by.len() + 1 {
        return None;
    }

    let data_type = |symbol: &Symbol| {
        let field = schema.field_with_name(&symbol.to_string()).ok()?;
        Some(field.data_type().clone())
    };
    let key_type = data_type(&key)?;
    let hashed_key = count_distinct_hashes_key(&key_type);
    if !hashed_key {
        count_distinct_key_bits(&key_type)?;
    }
    let group_types = group_by.iter().map(data_type).collect::<Option<Vec<_>>>()?;
    GroupLayout::try_create(group_types)?;

    // Each thread keeps a table of the groups it met. With more groups than this, those
    // tables leave the CPU caches, and the regular aggregation is as fast with less memory.
    if !group_by.is_empty() && estimated_groups.is_some_and(|groups| groups > MAX_GROUPS) {
        return None;
    }

    Some(MatchedKeyLayout {
        key,
        key_type,
        hashed_key,
    })
}

/// `COUNT` of the distinct values of one integer, Date, Timestamp, Decimal or string/binary
/// column on one node, in total or per group of integer, Date, Timestamp or Decimal64 columns
/// that pack into 64 bits.
pub struct CountDistinct {
    input: PhysicalPlan,
    group_by: Vec<Symbol>,
    key: Symbol,
    hashed_key: bool,
    count_null: bool,
    /// The estimated pairs of group and key, or keys, to choose the number of buckets.
    estimated_keys: f64,
    outputs: Vec<CountDistinctOutput>,
}

/// Distributed worker counterpart of [`CountDistinct`]: replaces the `AggregatePartial(count)` over
/// `AggregateFinal(GROUP BY g, key)` fragment above a global `(g, key)` shuffle so every worker
/// counts its shard of distinct keys in compact cache-sized buckets instead of building two
/// generic `AggregateHashTable`s, then emits serialized `COUNT` states to the outer final stage.
pub struct DistributedCountDistinct {
    exchange_source: PhysicalPlan,
    before_group_by_schema: DataSchemaRef,
    group_final_output_schema: DataSchemaRef,
    inner_group_by: Vec<Symbol>,
    group_by: Vec<Symbol>,
    outer_agg_funcs: Vec<AggregateFunctionDesc>,
    key: Symbol,
    hashed_key: bool,
    count_null: bool,
    estimated_keys: f64,
}

impl CountDistinct {
    /// Matches `count_final`, a final aggregation of `COUNT` by `g` over the groups of a local
    /// `GROUP BY g, key` (optionally with plain inner `COUNT` rows when ungrouped). `g` may be
    /// empty. Returns `None` for other plans.
    pub fn try_create(count_final: &AggregateFinal) -> Option<Self> {
        let count_partial = AggregatePartial::from_physical_plan(&count_final.input)?;
        let group_final = AggregateFinal::from_physical_plan(&count_partial.input)?;
        let group_partial = AggregatePartial::from_physical_plan(&group_final.input)?;

        let group_by = &count_final.group_by;
        if count_final.agg_funcs.is_empty()
            || count_final.top_n.is_some()
            || count_partial.group_by != *group_by
            || count_partial.agg_funcs.len() != count_final.agg_funcs.len()
            || count_partial.rank_limit.is_some()
            || !group_final
                .agg_funcs
                .iter()
                .all(|func| is_plain(func, "count"))
            || group_final.top_n.is_some()
            || group_final.global_shuffled
            || group_final.allow_duplicate_groups
            || group_partial.group_by != group_final.group_by
            || group_partial.agg_funcs.len() != group_final.agg_funcs.len()
            || group_partial.rank_limit.is_some()
            || AggregateExpand::check_physical_plan(&group_partial.input)
            || group_partial.input.is_distributed_plan()
        {
            return None;
        }

        let schema = group_partial.input.output_schema().ok()?;
        let estimated_groups = count_final
            .stat_info
            .as_ref()
            .map(|info| info.estimated_rows);
        let matched =
            match_key_and_group_layout(&schema, group_by, &group_final.group_by, estimated_groups)?;

        // `sum0` of an inner `count`: see `RuleSplitGroupedCountDistinct`.
        let mut count_null = false;
        let mut outputs = Vec::with_capacity(count_final.agg_funcs.len());
        for func in &count_final.agg_funcs {
            outputs.push(match func.arg_indices.as_slice() {
                [arg] if is_plain(func, "sum0") => {
                    let rows = group_final
                        .agg_funcs
                        .iter()
                        .find(|rows| rows.output_column == *arg)?;
                    match rows.arg_indices.as_slice() {
                        [] => CountDistinctOutput::Rows(None),
                        [x] => {
                            CountDistinctOutput::Rows(Some(schema.index_of(&x.to_string()).ok()?))
                        }
                        _ => return None,
                    }
                }
                [arg] if is_plain(func, "count") && *arg == matched.key => {
                    CountDistinctOutput::Distinct
                }
                [] if is_plain(func, "count") && group_final.agg_funcs.is_empty() => {
                    count_null = matched.key_type.is_nullable();
                    CountDistinctOutput::Distinct
                }
                _ => return None,
            });
        }
        // A pair of a group and a NULL key would need one more bit.
        if count_null && !group_by.is_empty() {
            return None;
        }
        if outputs != [CountDistinctOutput::Distinct] && (count_null || !group_by.is_empty()) {
            return None;
        }

        Some(CountDistinct {
            input: group_partial.input.clone(),
            group_by: group_by.clone(),
            key: matched.key,
            hashed_key: matched.hashed_key,
            count_null,
            estimated_keys: group_final
                .stat_info
                .as_ref()
                .map_or(0.0, |info| info.estimated_rows),
            outputs,
        })
    }

    /// Matches the worker-local `AggregatePartial(count by g) <- AggregateFinal(GROUP BY g, key)`
    /// fragment receiving a global `(g, key)` shuffle in cluster mode.
    pub fn try_create_distributed(
        count_partial: &AggregatePartial,
    ) -> Option<DistributedCountDistinct> {
        let group_final = AggregateFinal::from_physical_plan(&count_partial.input)?;
        if !ExchangeSource::check_physical_plan(&group_final.input) || !group_final.global_shuffled
        {
            return None;
        }
        let [count] = count_partial.agg_funcs.as_slice() else {
            return None;
        };
        let group_by = &count_partial.group_by;
        if !is_plain(count, "count")
            || count_partial.rank_limit.is_some()
            || !group_final.agg_funcs.is_empty()
            || group_final.top_n.is_some()
            || group_final.allow_duplicate_groups
        {
            return None;
        }

        let estimated_groups = count_partial
            .stat_info
            .as_ref()
            .map(|info| info.estimated_rows);
        let matched = match_key_and_group_layout(
            &group_final.before_group_by_schema,
            group_by,
            &group_final.group_by,
            estimated_groups,
        )?;
        let count_null = match count.arg_indices.as_slice() {
            [] => matched.key_type.is_nullable(),
            [arg] if *arg == matched.key => false,
            _ => return None,
        };
        if count_null && !group_by.is_empty() {
            return None;
        }
        let group_final_output_schema = group_final.output_schema().ok()?;

        Some(DistributedCountDistinct {
            exchange_source: group_final.input.clone(),
            before_group_by_schema: group_final.before_group_by_schema.clone(),
            group_final_output_schema,
            inner_group_by: group_final.group_by.clone(),
            group_by: group_by.clone(),
            outer_agg_funcs: count_partial.agg_funcs.clone(),
            key: matched.key,
            hashed_key: matched.hashed_key,
            count_null,
            estimated_keys: group_final
                .stat_info
                .as_ref()
                .map_or(0.0, |info| info.estimated_rows),
        })
    }

    /// Builds the input of the inner `GROUP BY`, then counts with
    /// [`build_count_distinct_pipeline`]. The output has the schema of the final aggregation of the
    /// count: the count(s), then the group keys.
    pub fn build_pipeline(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let schema = self.input.output_schema()?;
        let key = schema.index_of(&self.key.to_string())?;
        let mut groups = Vec::with_capacity(self.group_by.len());
        let mut group_types = Vec::with_capacity(self.group_by.len());
        for group in &self.group_by {
            let index = schema.index_of(&group.to_string())?;
            groups.push(index);
            group_types.push(schema.field(index).data_type().clone());
        }
        let layout = GroupLayout::try_create(group_types)
            .ok_or_else(|| ErrorCode::Internal("CountDistinct group keys exceed 64 bits"))?;
        let max_threads = builder.settings.get_max_threads()?.max(1) as usize;
        let max_block_rows = builder.settings.get_max_block_size()? as usize;

        self.input.build_pipeline(builder)?;
        build_count_distinct_pipeline(&mut builder.main_pipeline, CountDistinctPipeline {
            key,
            string_key: self.hashed_key,
            groups,
            layout,
            count_null: self.count_null,
            outputs: self.outputs.clone(),
            estimated_keys: self.estimated_keys,
            max_threads,
            max_block_rows,
            ctx: builder.ctx.clone(),
        })
    }
}

impl DistributedCountDistinct {
    pub fn build_pipeline(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let max_threads = builder.settings.get_max_threads()?.max(1) as usize;
        let max_block_rows = builder.settings.get_max_block_size()? as usize;
        let max_block_bytes = builder.settings.get_max_block_bytes()? as usize;

        let inner_params = PipelineBuilder::build_aggregator_params(
            &builder.ctx,
            self.before_group_by_schema.clone(),
            &self.inner_group_by,
            &[],
            max_block_rows,
            max_block_bytes,
        )?;

        let old_inject = std::mem::replace(
            &mut builder.exchange_injector,
            AggregateInjector::create(inner_params.clone()),
        );
        self.exchange_source.build_pipeline(builder)?;
        builder.exchange_injector = old_inject;

        let raw_group_columns = inner_params.group_columns.clone();
        builder.main_pipeline.add_accumulating_transformer(|| {
            UnpackCountDistinctShuffle::create(raw_group_columns.clone())
        });

        // `UnpackCountDistinctShuffle` emits columns in `inner_group_by` order (`0..len`).
        let key = self
            .inner_group_by
            .iter()
            .position(|sym| sym == &self.key)
            .ok_or_else(|| ErrorCode::Internal("CountDistinct key missing from inner group by"))?;
        let mut groups = Vec::with_capacity(self.group_by.len());
        let mut group_types = Vec::with_capacity(self.group_by.len());
        for group in &self.group_by {
            let pos = self
                .inner_group_by
                .iter()
                .position(|sym| sym == group)
                .ok_or_else(|| {
                    ErrorCode::Internal("CountDistinct group key missing from inner group by")
                })?;
            groups.push(pos);
            group_types.push(inner_params.group_data_types[pos].clone());
        }
        let layout = GroupLayout::try_create(group_types)
            .ok_or_else(|| ErrorCode::Internal("CountDistinct group keys exceed 64 bits"))?;

        let cluster_nodes = builder.ctx.get_cluster().get_nodes().len().max(1) as f64;
        build_count_distinct_pipeline(&mut builder.main_pipeline, CountDistinctPipeline {
            key,
            string_key: self.hashed_key,
            groups,
            layout,
            count_null: self.count_null,
            outputs: vec![CountDistinctOutput::Distinct],
            estimated_keys: self.estimated_keys / cluster_nodes,
            max_threads,
            max_block_rows,
            ctx: builder.ctx.clone(),
        })?;

        let grouped = !self.group_by.is_empty();
        builder
            .main_pipeline
            .add_transformer(|| WrapCountDistinctStates::create(grouped));

        if grouped {
            let outer_params = PipelineBuilder::build_aggregator_params(
                &builder.ctx,
                self.group_final_output_schema.clone(),
                &self.group_by,
                &self.outer_agg_funcs,
                max_block_rows,
                max_block_bytes,
            )?;
            builder.exchange_injector = CountDistinctStatesInjector::create(outer_params);
        }
        Ok(())
    }
}
