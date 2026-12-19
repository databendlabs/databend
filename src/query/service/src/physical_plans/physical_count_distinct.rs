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

use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_sql::Symbol;
use databend_common_sql::executor::physical_plans::AggregateFunctionDesc;

use super::AggregateExpand;
use super::AggregateFinal;
use super::AggregatePartial;
use super::PhysicalPlanCast;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::processors::transforms::aggregator::CountDistinctOutput;
use crate::pipelines::processors::transforms::aggregator::CountDistinctPipeline;
use crate::pipelines::processors::transforms::aggregator::GroupLayout;
use crate::pipelines::processors::transforms::aggregator::build_count_distinct_pipeline;
use crate::pipelines::processors::transforms::aggregator::count_distinct_hashes_key;
use crate::pipelines::processors::transforms::aggregator::count_distinct_key_bits;

/// The estimated groups up to which [`CountDistinct`] counts per group.
const MAX_GROUPS: f64 = 2_000_000.0;

/// `COUNT` of the distinct values of one integer, Date, Timestamp or string column on one node,
/// in total or per group of integer, Date or Timestamp columns that pack into 64 bits. Strings
/// are counted by their 128-bit hash.
///
/// `COUNT(DISTINCT key)` is planned as a count of the groups of `GROUP BY key`, or with
/// `GROUP BY g`, a count per `g` of the groups of `GROUP BY g, key`, see
/// `RuleSplitGroupedCountDistinct`. Those two aggregations build a hash table of the pairs per
/// thread and merge them by pair in the final aggregation. The final aggregation of the count
/// builds the pipeline of [`build_count_distinct_pipeline`] instead, over the input of the inner
/// `GROUP BY`: the plan stays the same, the pairs are routed by hash to buckets whose hash sets
/// stay in the CPU cache, and only counts are added up.
///
/// Without `GROUP BY`, `COUNT(*)` and `COUNT(x)` next to `COUNT(DISTINCT key)` are planned as a
/// count of the rows of each key and the `sum0` of those counts: the streams count those rows
/// as they route the keys instead.
pub struct CountDistinct {
    input: PhysicalPlan,
    group_by: Vec<Symbol>,
    key: Symbol,
    /// Whether the key is a string, counted by its 128-bit hash.
    string_key: bool,
    /// Whether a NULL key counts as one value, as in a count of all groups. Otherwise NULL keys
    /// are skipped, as in a count of the group keys. Only without group keys.
    count_null: bool,
    /// The estimated pairs of group and key, or keys, to choose the number of buckets.
    estimated_keys: f64,
    /// What each output column counts, in the order of the aggregate functions of the count.
    outputs: Vec<CountDistinctOutput<Symbol>>,
}

/// Whether `func` is the plain `COUNT` that returns a `UInt64`.
fn is_count(func: &AggregateFunctionDesc) -> bool {
    func.sig.name.eq_ignore_ascii_case("count")
        && func.sig.udaf.is_none()
        && func.sig.params.is_empty()
        && func.sig.order_by.is_empty()
        && func.sig.return_type == DataType::Number(NumberDataType::UInt64)
}

impl CountDistinct {
    /// Matches `count_final`, a final aggregation of `COUNT` by `g` over the groups of a local
    /// `GROUP BY g, key` with no aggregate functions. `g` may be empty. Returns `None` for other
    /// plans.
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
            || !group_final.agg_funcs.iter().all(is_count)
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
        let data_type = |symbol: &Symbol| {
            let field = schema.field_with_name(&symbol.to_string()).ok()?;
            Some(field.data_type().clone())
        };
        let key_type = data_type(key)?;
        let string_key = count_distinct_hashes_key(&key_type);
        if !string_key {
            count_distinct_key_bits(&key_type)?;
        }
        let group_types = group_by.iter().map(data_type).collect::<Option<Vec<_>>>()?;
        GroupLayout::try_create(group_types)?;
        // Each function of the count is a count of the pairs, or with `count(DISTINCT key)`
        // next to `count(*)` or `count(x)`, see `RuleSplitGroupedCountDistinct`, a count of the
        // keys or the `sum0` of the rows that the inner `GROUP BY` counted per pair.
        let mut count_null = false;
        let mut outputs = Vec::with_capacity(count_final.agg_funcs.len());
        for func in &count_final.agg_funcs {
            let rows = group_final.agg_funcs.iter().find(|rows| {
                func.sig.name.eq_ignore_ascii_case("sum0")
                    && func.sig.udaf.is_none()
                    && func.sig.params.is_empty()
                    && func.sig.order_by.is_empty()
                    && func.sig.return_type == DataType::Number(NumberDataType::UInt64)
                    && func.arg_indices == [rows.output_column]
            });
            outputs.push(match (rows, func.arg_indices.as_slice()) {
                (Some(rows), _) => match rows.arg_indices.as_slice() {
                    [] => CountDistinctOutput::Rows(None),
                    [arg] => CountDistinctOutput::Rows(Some(*arg)),
                    _ => return None,
                },
                (None, []) if is_count(func) && group_final.agg_funcs.is_empty() => {
                    count_null = key_type.is_nullable();
                    CountDistinctOutput::Distinct
                }
                (None, [arg]) if is_count(func) && arg == key => CountDistinctOutput::Distinct,
                _ => return None,
            });
        }
        // A pair of a group and a NULL key would need one more bit, and the rows of each group
        // a table of the groups in each stream.
        let counts_rows = outputs
            .iter()
            .any(|output| *output != CountDistinctOutput::Distinct);
        if (count_null || counts_rows || outputs.len() != 1) && !group_by.is_empty() {
            return None;
        }
        // The counts of the keys are all the same: with or without NULL.
        if count_null && outputs.len() != 1 {
            return None;
        }
        // Each thread keeps a table of the groups it met. With more groups than this, those
        // tables leave the CPU caches, and the regular aggregation is as fast with less memory.
        let estimated_groups = count_final
            .stat_info
            .as_ref()
            .map(|info| info.estimated_rows);
        if !group_by.is_empty() && estimated_groups.is_some_and(|groups| groups > MAX_GROUPS) {
            return None;
        }

        Some(CountDistinct {
            input: group_partial.input.clone(),
            group_by: group_by.clone(),
            key: *key,
            string_key,
            count_null,
            estimated_keys: group_final
                .stat_info
                .as_ref()
                .map_or(0.0, |info| info.estimated_rows),
            outputs,
        })
    }

    /// Builds the input of the inner `GROUP BY`, then counts with
    /// [`build_count_distinct_pipeline`]. The output has the schema of the final aggregation of the
    /// count: the count, then the group keys.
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
        let layout = GroupLayout::try_create(group_types).ok_or_else(|| {
            databend_common_exception::ErrorCode::Internal(
                "CountDistinct group keys exceed 64 bits",
            )
        })?;
        let outputs = self
            .outputs
            .iter()
            .map(|output| {
                Ok(match output {
                    CountDistinctOutput::Distinct => CountDistinctOutput::Distinct,
                    CountDistinctOutput::Rows(None) => CountDistinctOutput::Rows(None),
                    CountDistinctOutput::Rows(Some(column)) => {
                        CountDistinctOutput::Rows(Some(schema.index_of(&column.to_string())?))
                    }
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let max_threads = builder.settings.get_max_threads()?.max(1) as usize;
        let max_block_rows = builder.settings.get_max_block_size()? as usize;

        self.input.build_pipeline(builder)?;
        build_count_distinct_pipeline(&mut builder.main_pipeline, CountDistinctPipeline {
            key,
            string_key: self.string_key,
            groups,
            layout,
            count_null: self.count_null,
            outputs,
            estimated_keys: self.estimated_keys,
            max_threads,
            max_block_rows,
            ctx: builder.ctx.clone(),
        })
    }
}
