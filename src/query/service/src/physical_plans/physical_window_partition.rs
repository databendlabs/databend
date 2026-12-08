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

use databend_common_catalog::plan::DataSourcePlan;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::types::DataType;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::Symbol;
use databend_common_sql::executor::physical_plans::AggregateFunctionDesc;
use databend_common_sql::executor::physical_plans::SortDesc;
use databend_common_sql::plans::WindowFuncFrameBound;

use crate::physical_plans::WindowFunction;
use crate::physical_plans::WindowSpec;
use crate::physical_plans::explain::PlanStatsInfo;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::format::WindowPartitionFormatter;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::memory_settings::MemorySettingsExt;
use crate::pipelines::processors::transforms::PartitionHasher;
use crate::pipelines::processors::transforms::PartitionKeys;
use crate::pipelines::processors::transforms::SharedGroups;
use crate::pipelines::processors::transforms::SpillMerge;
use crate::pipelines::processors::transforms::TransformWindowAggregateCollect;
use crate::pipelines::processors::transforms::TransformWindowAggregateOutput;
use crate::pipelines::processors::transforms::TransformWindowAggregateShards;
use crate::pipelines::processors::transforms::TransformWindowBucketCollect;
use crate::pipelines::processors::transforms::TransformWindowBucketSort;
use crate::pipelines::processors::transforms::TransformWindowTopNCompact;
use crate::pipelines::processors::transforms::WindowAggregateMerge;
use crate::pipelines::processors::transforms::WindowAggregatePublish;
use crate::pipelines::processors::transforms::WindowAggregates;
use crate::pipelines::processors::transforms::WindowBucketFanout;
use crate::pipelines::processors::transforms::WindowFunctionInfo;
use crate::spillers::SortSpillerImpl;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct WindowPartition {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
    pub partition_by: Vec<Symbol>,
    pub order_by: Vec<SortDesc>,
    pub top_n: Option<WindowPartitionTopN>,

    pub stat_info: Option<PlanStatsInfo>,
}

#[typetag::serde]
impl IPhysicalPlan for WindowPartition {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        Ok(WindowPartitionFormatter::create(self))
    }

    #[recursive::recursive]
    fn try_find_single_data_source(&self) -> Option<&DataSourcePlan> {
        self.input.try_find_single_data_source()
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        let input = children.pop().unwrap();
        PhysicalPlan::new(WindowPartition {
            meta: self.meta.clone(),
            input,
            partition_by: self.partition_by.clone(),
            order_by: self.order_by.clone(),
            top_n: self.top_n.clone(),
            stat_info: self.stat_info.clone(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        builder.window_order_required = false;
        self.input.build_pipeline(builder)?;

        let plan_schema = self.output_schema()?;

        let partition_by = self
            .partition_by
            .iter()
            .map(|index| plan_schema.index_of(&index.to_string()))
            .collect::<Result<Vec<_>>>()?;

        let sort_desc = self
            .order_by
            .iter()
            .map(|desc| {
                let offset = plan_schema.index_of(&desc.order_by.to_string())?;
                Ok(SortColumnDescription {
                    offset,
                    asc: desc.asc,
                    nulls_first: desc.nulls_first,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let top_n = self.top_n.as_ref().map(|top_n| (top_n.top, top_n.func));
        build_window_partition_pipeline(builder, plan_schema, partition_by, sort_desc, top_n, None)
    }
}

/// A top-n window function is cut before the window only for a smaller `top`: past it
/// the cut drops few rows and costs more than it saves.
const MAX_PRE_FILTER_TOP: usize = 10000;

/// Groups the rows of a window with `partition_by` into whole partitions, each sorted by
/// `sort_desc`, on every output of the pipeline, for a window to run on each.
///
/// `sort_desc` starts with the `partition_by` columns. Each input stream keeps its
/// blocks as they come and records each row in a bucket by a hash of its partition key
/// (see `window_buckets`); no block is split. When all input has arrived, the outputs
/// take the buckets one at a time, sort each by `sort_desc`, and gather its rows once.
/// Under memory pressure, by the window memory settings, a stream spills its buckets.
///
/// With `top_n`, each input stream drops the rows that rank beyond `top` of their
/// partition among the rows it sees, as they arrive, and a sorted bucket drops the rest
/// before its rows are gathered. With `rank`, the rank of each row is added as the last
/// column, so a ranking window needs no window transform.
pub(crate) fn build_window_partition_pipeline(
    builder: &mut PipelineBuilder,
    schema: DataSchemaRef,
    partition_by: Vec<usize>,
    sort_desc: Vec<SortColumnDescription>,
    top_n: Option<(usize, WindowPartitionTopNFunc)>,
    rank: Option<WindowPartitionTopNFunc>,
) -> Result<()> {
    // A partition column can be named twice, as after decorrelation; the sort key names
    // it once. The partition key is the shortest prefix of the sort key that covers all
    // partition columns.
    let mut partition_by = partition_by;
    let mut seen = std::collections::HashSet::new();
    partition_by.retain(|offset| seen.insert(*offset));
    let num_partition_keys = sort_desc
        .iter()
        .position(|desc| !partition_by.contains(&desc.offset))
        .unwrap_or(sort_desc.len());
    if partition_by.is_empty()
        || sort_desc[..num_partition_keys]
            .iter()
            .map(|desc| desc.offset)
            .collect::<std::collections::HashSet<_>>()
            != seen
    {
        return Err(ErrorCode::Internal(format!(
            "window partition sort {sort_desc:?} must start with the partition columns {partition_by:?}"
        )));
    }

    let settings = builder.settings.clone();
    let outputs = builder.main_pipeline.output_len();

    let ctx = builder.ctx.clone();
    let spiller = SortSpillerImpl::with_memory_settings(
        ctx.clone(),
        MemorySettings::from_window_settings(&ctx)?,
    )?;
    let max_block_size = settings.get_max_block_size()? as usize;
    let batch_rows = match settings.get_window_partition_sort_block_size()? as usize {
        0 => max_block_size,
        size => size.min(max_block_size),
    };
    let top_n = top_n.filter(|(top, _)| *top < MAX_PRE_FILTER_TOP);

    if let Some((top, func)) = top_n {
        // Most rows of a top-n window are dropped as they arrive, before they are kept.
        builder.main_pipeline.add_accumulating_transformer(|| {
            TransformWindowTopNCompact::new(sort_desc.clone(), num_partition_keys, top, func)
        });
    }

    // Fails here on key types it cannot hash, so creating the collectors cannot.
    PartitionHasher::create(schema.clone(), &partition_by)?;
    builder.main_pipeline.add_accumulating_transformer(|| {
        TransformWindowBucketCollect::new(
            PartitionHasher::create(schema.clone(), &partition_by).unwrap(),
            spiller.clone(),
            sort_desc.clone(),
        )
    });

    let inputs = (0..outputs)
        .map(|_| InputPort::create())
        .collect::<Vec<_>>();
    let fanout_outputs = (0..outputs)
        .map(|_| OutputPort::create())
        .collect::<Vec<_>>();
    builder
        .main_pipeline
        .add_pipe(Pipe::create(outputs, outputs, vec![PipeItem::create(
            ProcessorPtr::create(WindowBucketFanout::create(
                inputs.clone(),
                fanout_outputs.clone(),
            )),
            inputs,
            fanout_outputs,
        )]));

    let merge = SpillMerge {
        schema,
        enable_fixed_rows: settings.get_enable_fixed_rows_sort()?,
        enable_loser_tree: settings.get_enable_loser_tree_merge_sort()?,
    };
    builder.main_pipeline.add_transform(|input, output| {
        Ok(ProcessorPtr::create(TransformWindowBucketSort::create(
            input,
            output,
            spiller.clone(),
            merge.clone(),
            num_partition_keys,
            &sort_desc,
            top_n,
            rank,
            batch_rows,
        )?))
    })
}

/// Builds a ranking window in the sort of its input, when it can: the sorted buckets
/// rank their rows as they give them out, in place of a window transform. Returns
/// whether it did.
///
/// The window must read the sort of `input` by its partition and order.
pub(crate) fn try_build_window_rank(
    builder: &mut PipelineBuilder,
    input: &PhysicalPlan,
    window: &WindowSpec,
) -> Result<bool> {
    let Some(partition) = input.as_any().downcast_ref::<WindowPartition>() else {
        return Ok(false);
    };
    let rank = match &window.func {
        WindowFunction::RowNumber => WindowPartitionTopNFunc::RowNumber,
        WindowFunction::Rank => WindowPartitionTopNFunc::Rank,
        WindowFunction::DenseRank => WindowPartitionTopNFunc::DenseRank,
        _ => return Ok(false),
    };
    let num_partition_by = window.partition_by.len();
    if window.partition_by.is_empty()
        || partition.partition_by != window.partition_by
        || partition.order_by.len() != num_partition_by + window.order_by.len()
        || partition.order_by[num_partition_by..] != window.order_by[..]
    {
        return Ok(false);
    }

    builder.window_order_required = false;
    partition.input.build_pipeline(builder)?;
    let schema = partition.output_schema()?;
    let partition_by = partition
        .partition_by
        .iter()
        .map(|index| schema.index_of(&index.to_string()))
        .collect::<Result<Vec<_>>>()?;
    let sort_desc = partition
        .order_by
        .iter()
        .map(|desc| {
            let offset = schema.index_of(&desc.order_by.to_string())?;
            Ok(SortColumnDescription {
                offset,
                asc: desc.asc,
                nulls_first: desc.nulls_first,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let top_n = partition
        .top_n
        .as_ref()
        .map(|top_n| (top_n.top, top_n.func));
    build_window_partition_pipeline(builder, schema, partition_by, sort_desc, top_n, Some(rank))?;
    Ok(true)
}

/// Builds aggregate windows over whole partitions in place of the sort of their input,
/// when they all are: see `window_aggregate`. Returns whether it did.
///
/// The windows must read the sort of `input` by their common partition, have no ORDER
/// BY, and span whole partitions; their aggregates must not order their own input.
pub(crate) fn try_build_window_aggregates(
    builder: &mut PipelineBuilder,
    input: &PhysicalPlan,
    windows: &[WindowSpec],
) -> Result<bool> {
    let Some(partition) = input.as_any().downcast_ref::<WindowPartition>() else {
        return Ok(false);
    };
    let whole_partition = |window: &WindowSpec, bound: &WindowFuncFrameBound| match bound {
        WindowFuncFrameBound::Preceding(None) | WindowFuncFrameBound::Following(None) => true,
        // Without ORDER BY every row is a peer of every other.
        WindowFuncFrameBound::CurrentRow => window.window_frame.units.is_range(),
        _ => false,
    };
    // `sum` over intervals keeps months and days apart as it adds rows, but folds them
    // into microseconds as it merges states, so it must add every row of a partition.
    let mergeable = |desc: &AggregateFunctionDesc| {
        desc.sig.order_by.is_empty()
            && !desc
                .sig
                .args
                .iter()
                .any(|arg| matches!(arg.remove_nullable(), DataType::Interval))
    };
    let eligible = |window: &WindowSpec| {
        matches!(&window.func, WindowFunction::Aggregate(desc) if mergeable(desc))
            && !window.partition_by.is_empty()
            && partition.partition_by == window.partition_by
            && window.order_by.is_empty()
            && whole_partition(window, &window.window_frame.start_bound)
            && whole_partition(window, &window.window_frame.end_bound)
    };
    if windows.is_empty() || !windows.iter().all(eligible) {
        return Ok(false);
    }

    let schema = partition.output_schema()?;
    let partition_by = windows[0]
        .partition_by
        .iter()
        .map(|index| schema.index_of(&index.to_string()))
        .collect::<Result<Vec<_>>>()?;
    if !PartitionKeys::supports(&schema, &partition_by) {
        return Ok(false);
    }

    builder.window_order_required = false;
    partition.input.build_pipeline(builder)?;
    let aggs = windows
        .iter()
        .map(
            |window| match WindowFunctionInfo::try_create(&window.func, &schema)? {
                WindowFunctionInfo::Aggregate(agg, args) => Ok((agg, args)),
                _ => unreachable!("an aggregate window function"),
            },
        )
        .collect::<Result<Vec<_>>>()?;
    let aggregates = WindowAggregates { aggs };

    let ctx = builder.ctx.clone();
    let spiller = SortSpillerImpl::with_memory_settings(
        ctx.clone(),
        MemorySettings::from_window_settings(&ctx)?,
    )?;
    let shared = SharedGroups::create(&aggregates)?;
    // Fails here, if at all, so creating the processors cannot.
    PartitionKeys::create(schema.clone(), &partition_by)?;
    builder.main_pipeline.add_accumulating_transformer(|| {
        TransformWindowAggregateCollect::create(
            PartitionKeys::create(schema.clone(), &partition_by).unwrap(),
            shared.clone(),
            spiller.clone(),
        )
    });

    let outputs = builder.main_pipeline.output_len();
    let inputs = (0..outputs)
        .map(|_| InputPort::create())
        .collect::<Vec<_>>();
    let merge_outputs = (0..outputs)
        .map(|_| OutputPort::create())
        .collect::<Vec<_>>();
    builder
        .main_pipeline
        .add_pipe(Pipe::create(outputs, outputs, vec![PipeItem::create(
            ProcessorPtr::create(WindowAggregateMerge::create(
                inputs.clone(),
                merge_outputs.clone(),
                shared.clone(),
            )),
            inputs,
            merge_outputs,
        )]));
    builder.main_pipeline.add_transform(|input, output| {
        Ok(ProcessorPtr::create(
            TransformWindowAggregateShards::create(
                input,
                output,
                PartitionKeys::create(schema.clone(), &partition_by)?,
                spiller.clone(),
            ),
        ))
    })?;
    // Every shard has its values once every shard processor finishes.
    let inputs = (0..outputs)
        .map(|_| InputPort::create())
        .collect::<Vec<_>>();
    let publish_outputs = (0..outputs)
        .map(|_| OutputPort::create())
        .collect::<Vec<_>>();
    builder
        .main_pipeline
        .add_pipe(Pipe::create(outputs, outputs, vec![PipeItem::create(
            ProcessorPtr::create(WindowAggregatePublish::create(
                inputs.clone(),
                publish_outputs.clone(),
            )),
            inputs,
            publish_outputs,
        )]));
    builder.main_pipeline.add_transform(|input, output| {
        Ok(ProcessorPtr::create(
            TransformWindowAggregateOutput::create(
                input,
                output,
                PartitionKeys::create(schema.clone(), &partition_by)?,
                spiller.clone(),
            ),
        ))
    })?;
    Ok(true)
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct WindowPartitionTopN {
    pub func: WindowPartitionTopNFunc,
    pub top: usize,
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub enum WindowPartitionTopNFunc {
    RowNumber,
    Rank,
    DenseRank,
}
