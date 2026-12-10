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
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::AccumulatingTransformer;
use databend_common_pipeline_transforms::Transformer;
use databend_common_sql::Symbol;

use super::AggregateExpand;
use super::AggregateFinal;
use super::AggregatePartial;
use super::PhysicalPlanCast;
use crate::physical_plans::explain::PlanStatsInfo;
use crate::physical_plans::format::CountDistinctFormatter;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::processors::transforms::aggregator::CountDistinctBuild;
use crate::pipelines::processors::transforms::aggregator::CountDistinctScatter;
use crate::pipelines::processors::transforms::aggregator::CountDistinctSum;
use crate::pipelines::processors::transforms::aggregator::is_count_distinct_key_type;
use crate::servers::flight::v1::exchange::ExchangeShuffleTransform;

/// The slots all hash sets may allocate up front from the estimated number of keys, 512 MiB of
/// `u64`. Beyond it they grow as they fill.
const MAX_PREALLOCATED_SLOTS: usize = 1 << 26;

/// `COUNT` of the distinct values of one integer, Date or Timestamp column on one node.
///
/// Replaces the two aggregations that `COUNT(DISTINCT key)` is rewritten into, a count of the
/// groups of `GROUP BY key`. That plan builds a hash table of the keys per thread and merges them
/// by key in the final aggregation. Here each key is routed by its hash to one thread instead, so
/// every thread counts its own keys in a hash set of `u64` and the counts only need adding up.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct CountDistinct {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    /// The counted column of `input`.
    pub key: Symbol,
    /// Whether a NULL key counts as one value, as in a count of all groups. Otherwise NULL keys
    /// are skipped, as in a count of the group keys.
    pub count_null: bool,
    pub output_column: Symbol,
    /// The estimated number of distinct keys, to size the hash sets.
    pub estimated_keys: f64,
    pub stat_info: Option<PlanStatsInfo>,
}

#[typetag::serde]
impl IPhysicalPlan for CountDistinct {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    fn output_schema(&self) -> Result<DataSchemaRef> {
        Ok(DataSchemaRefExt::create(vec![DataField::new(
            &self.output_column.to_string(),
            DataType::Number(NumberDataType::UInt64),
        )]))
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(CountDistinctFormatter::create(self))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let mut plan = self.clone();
        plan.input = children.remove(0);
        PhysicalPlan::new(plan)
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let key = self
            .input
            .output_schema()?
            .index_of(&self.key.to_string())?;
        let partitions = builder.settings.get_max_threads()?.max(1) as usize;
        let null_seen = self.count_null.then(|| Arc::new(AtomicBool::new(false)));

        self.input.build_pipeline(builder)?;
        builder.main_pipeline.add_transform(|input, output| {
            Ok(ProcessorPtr::create(Transformer::create(
                input,
                output,
                CountDistinctScatter::create(key, partitions, null_seen.clone()),
            )))
        })?;

        let inputs = builder.main_pipeline.output_len();
        let shuffle = ExchangeShuffleTransform::create(inputs, partitions, partitions);
        let shuffle_inputs = shuffle.get_inputs();
        let shuffle_outputs = shuffle.get_outputs();
        builder
            .main_pipeline
            .add_pipe(Pipe::create(inputs, partitions, vec![PipeItem::create(
                ProcessorPtr::create(Box::new(shuffle)),
                shuffle_inputs,
                shuffle_outputs,
            )]));

        let capacity = hash_set_capacity(self.estimated_keys, partitions);
        builder.main_pipeline.add_transform(|input, output| {
            Ok(ProcessorPtr::create(AccumulatingTransformer::create(
                input,
                output,
                CountDistinctBuild::create(capacity),
            )))
        })?;

        builder.main_pipeline.try_resize(1)?;
        builder.main_pipeline.add_transform(|input, output| {
            Ok(ProcessorPtr::create(AccumulatingTransformer::create(
                input,
                output,
                CountDistinctSum::create(null_seen.clone()),
            )))
        })
    }
}

/// The slots of each hash set: twice the keys estimated for one partition, as a set grows once
/// half full, rounded down to a power of two within `MAX_PREALLOCATED_SLOTS` for all of them.
fn hash_set_capacity(estimated_keys: f64, partitions: usize) -> usize {
    let keys = (estimated_keys.max(0.0) / partitions as f64).min(usize::MAX as f64) as usize;
    let wanted = keys.saturating_mul(2).saturating_add(2);
    let limit = (MAX_PREALLOCATED_SLOTS / partitions).max(256);
    let limit = 1 << (usize::BITS - 1 - limit.leading_zeros());
    wanted.min(limit)
}

impl CountDistinct {
    /// Turns `plan`, a final aggregation of `COUNT` over the groups of a local `GROUP BY` of one
    /// key with no aggregate functions, into a [`CountDistinct`] over the input of that `GROUP
    /// BY`. Returns `None` for other plans.
    pub fn try_create(plan: &PhysicalPlan) -> Option<PhysicalPlan> {
        let count_final = AggregateFinal::from_physical_plan(plan)?;
        let count_partial = AggregatePartial::from_physical_plan(&count_final.input)?;
        let group_final = AggregateFinal::from_physical_plan(&count_partial.input)?;
        let group_partial = AggregatePartial::from_physical_plan(&group_final.input)?;

        let [count] = count_final.agg_funcs.as_slice() else {
            return None;
        };
        let is_count = count.sig.name.eq_ignore_ascii_case("count")
            && count.sig.udaf.is_none()
            && count.sig.params.is_empty()
            && count.sig.order_by.is_empty()
            && count.sig.return_type == DataType::Number(NumberDataType::UInt64);
        if !is_count
            || !count_final.group_by.is_empty()
            || !count_partial.group_by.is_empty()
            || count_partial.agg_funcs.len() != 1
        {
            return None;
        }

        let [key] = group_final.group_by.as_slice() else {
            return None;
        };
        if !group_final.agg_funcs.is_empty()
            || group_final.top_n.is_some()
            || group_final.global_shuffled
            || group_final.allow_duplicate_groups
            || group_partial.group_by != group_final.group_by
            || !group_partial.agg_funcs.is_empty()
            || group_partial.rank_limit.is_some()
            || AggregateExpand::check_physical_plan(&group_partial.input)
            || group_partial.input.is_distributed_plan()
        {
            return None;
        }

        let key_type = group_partial
            .input
            .output_schema()
            .ok()?
            .field_with_name(&key.to_string())
            .ok()?
            .data_type()
            .clone();
        if !is_count_distinct_key_type(&key_type) {
            return None;
        }
        let count_null = match count.arg_indices.as_slice() {
            [] => key_type.is_nullable(),
            [arg] if arg == key => false,
            _ => return None,
        };

        Some(PhysicalPlan::new(CountDistinct {
            meta: PhysicalPlanMeta::new("CountDistinct"),
            input: group_partial.input.clone(),
            key: *key,
            count_null,
            output_column: count.output_column,
            estimated_keys: group_final
                .stat_info
                .as_ref()
                .map_or(0.0, |info| info.estimated_rows),
            stat_info: count_final.stat_info.clone(),
        }))
    }
}
