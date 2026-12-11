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

use databend_common_exception::ErrorCode;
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
use crate::pipelines::processors::transforms::aggregator::CountDistinctCombine;
use crate::pipelines::processors::transforms::aggregator::CountDistinctScatter;
use crate::pipelines::processors::transforms::aggregator::CountDistinctSum;
use crate::pipelines::processors::transforms::aggregator::GroupLayout;
use crate::pipelines::processors::transforms::aggregator::count_distinct_key_bits;
use crate::servers::flight::v1::exchange::ExchangeShuffleTransform;

/// The bytes all hash sets may allocate up front from the estimated number of keys. Beyond it
/// they grow as they fill.
const MAX_PREALLOCATED_BYTES: usize = 512 << 20;

/// `COUNT` of the distinct values of one integer, Date or Timestamp column on one node, in total
/// or per group of such columns that pack into 64 bits.
///
/// Replaces the two aggregations that `COUNT(DISTINCT key)` is rewritten into: a count of the
/// groups of `GROUP BY key`, or with `GROUP BY g`, a count per `g` of the groups of
/// `GROUP BY g, key`, see `RuleSplitGroupedCountDistinct`. That plan builds a hash table of the
/// pairs per thread and merges them by pair in the final aggregation. Here each pair is routed by
/// its hash to one thread instead, so every thread counts its own pairs in a hash set of fixed
/// size slots, and only the counts per group are added up across threads.
///
/// ```text
/// scan threads          partition threads               partition threads
/// pack g, hash key ──►  set of (g, key) ── count by g ──►  sum counts of g ──► (count, g)
///   route by both                              route by g
/// ```
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct CountDistinct {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    /// The group keys, columns of `input`.
    pub group_by: Vec<Symbol>,
    /// The counted column of `input`.
    pub key: Symbol,
    /// Whether a NULL key counts as one value, as in a count of all groups. Otherwise NULL keys
    /// are skipped, as in a count of the group keys. Only without group keys.
    pub count_null: bool,
    pub output_column: Symbol,
    /// The estimated number of distinct keys, or pairs of group and key, to size the hash sets.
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

    /// The count, then the group keys, as the final aggregation it replaces.
    fn output_schema(&self) -> Result<DataSchemaRef> {
        let input = self.input.output_schema()?;
        let mut fields = vec![DataField::new(
            &self.output_column.to_string(),
            DataType::Number(NumberDataType::UInt64),
        )];
        for group in &self.group_by {
            fields.push(input.field_with_name(&group.to_string())?.clone());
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
        Ok(CountDistinctFormatter::create(self))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let mut plan = self.clone();
        plan.input = children.remove(0);
        PhysicalPlan::new(plan)
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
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
        let grouped = !layout.is_empty();
        let partitions = builder.settings.get_max_threads()?.max(1) as usize;
        let max_block_rows = builder.settings.get_max_block_size()? as usize;
        let null_seen = self.count_null.then(|| Arc::new(AtomicBool::new(false)));

        self.input.build_pipeline(builder)?;
        builder.main_pipeline.add_transform(|input, output| {
            Ok(ProcessorPtr::create(AccumulatingTransformer::create(
                input,
                output,
                CountDistinctScatter::create(
                    key,
                    groups.clone(),
                    layout.clone(),
                    partitions,
                    null_seen.clone(),
                ),
            )))
        })?;
        add_shuffle(builder, partitions);

        let group_bits = grouped.then(|| layout.bits());
        let slot_bytes = CountDistinctBuild::slot_bytes(group_bits);
        let slots = hash_set_slots(self.estimated_keys, partitions, slot_bytes);
        builder.main_pipeline.add_transform(|input, output| {
            Ok(ProcessorPtr::create(AccumulatingTransformer::create(
                input,
                output,
                CountDistinctBuild::create(slots, partitions, group_bits),
            )))
        })?;

        if grouped {
            add_shuffle(builder, partitions);
            return builder.main_pipeline.add_transform(|input, output| {
                Ok(ProcessorPtr::create(AccumulatingTransformer::create(
                    input,
                    output,
                    CountDistinctCombine::create(layout.clone(), max_block_rows),
                )))
            });
        }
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

/// Delivers block `i` of the `ExchangeShuffleMeta` of each output to partition `i`.
fn add_shuffle(builder: &mut PipelineBuilder, partitions: usize) {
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
}

/// The slots of each hash set: two and a half times the keys estimated for one partition, as a
/// set grows once half full and the estimate and the split among partitions are not exact, as
/// long as all sets fit in `MAX_PREALLOCATED_BYTES`.
fn hash_set_slots(estimated_keys: f64, partitions: usize, slot_bytes: usize) -> usize {
    let keys = (estimated_keys.max(0.0) / partitions as f64).min(usize::MAX as f64) as usize;
    let wanted = (keys / 2).saturating_mul(5).saturating_add(16);
    wanted.min((MAX_PREALLOCATED_BYTES / slot_bytes / partitions).max(256))
}

impl CountDistinct {
    /// Turns `plan`, a final aggregation of `COUNT` by `g` over the groups of a local
    /// `GROUP BY g, key` with no aggregate functions, into a [`CountDistinct`] over the input of
    /// that `GROUP BY`. `g` may be empty. Returns `None` for other plans.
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
        let group_by = &count_final.group_by;
        if !is_count
            || count_final.top_n.is_some()
            || count_partial.group_by != *group_by
            || count_partial.agg_funcs.len() != 1
            || count_partial.rank_limit.is_some()
        {
            return None;
        }

        // The inner group keys are `g` and one more, the counted key.
        let mut keys = group_final
            .group_by
            .iter()
            .filter(|key| !group_by.contains(key));
        let (Some(key), None) = (keys.next(), keys.next()) else {
            return None;
        };
        if group_final.group_by.len() != group_by.len() + 1
            || !group_final.agg_funcs.is_empty()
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

        let schema = group_partial.input.output_schema().ok()?;
        let data_type = |symbol: &Symbol| {
            let field = schema.field_with_name(&symbol.to_string()).ok()?;
            Some(field.data_type().clone())
        };
        let key_type = data_type(key)?;
        count_distinct_key_bits(&key_type)?;
        let group_types = group_by.iter().map(data_type).collect::<Option<Vec<_>>>()?;
        GroupLayout::try_create(group_types)?;
        let count_null = match count.arg_indices.as_slice() {
            [] => key_type.is_nullable(),
            [arg] if arg == key => false,
            _ => return None,
        };
        // A pair of a group and a NULL key would need one more bit.
        if count_null && !group_by.is_empty() {
            return None;
        }

        Some(PhysicalPlan::new(CountDistinct {
            meta: PhysicalPlanMeta::new("CountDistinct"),
            input: group_partial.input.clone(),
            group_by: group_by.clone(),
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
