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

//! The scan is distributed by block. Only narrow posting fragments cross
//! the range exchange. The root collects one completion record per writer.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::SortColumnDescription;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sinks::Sink;
use databend_common_pipeline::sinks::Sinker;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_storages_fuse::secondary_index::bulk;
use databend_common_storages_fuse::secondary_index::bulk::BulkLayout;
use databend_common_storages_fuse::secondary_index::bulk::BulkLoad;
use databend_common_storages_fuse::secondary_index::bulk::BulkOutput;
use databend_common_storages_fuse::secondary_index::bulk::BulkPlan;
use parking_lot::Mutex;

use crate::interpreters::common::table_maintenance::execute_pipeline;
use crate::physical_plans::Exchange;
use crate::physical_plans::IPhysicalPlan;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::builders::SortPipelineBuilder;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::servers::flight::v1::exchange::DataExchange;
use crate::servers::flight::v1::exchange::ExchangeInjector;
use crate::servers::flight::v1::exchange::ExchangeSorting;
use crate::servers::flight::v1::scatter::FlightScatter;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::spillers::SortSpillerImpl;

pub(crate) async fn bulk_load(ctx: &Arc<QueryContext>, load: BulkLoad) -> Result<BulkOutput> {
    let plan = load
        .plan(ctx.clone(), &SortSpillerImpl::new(ctx.clone())?)
        .await?;
    let layout = plan.layout.clone();
    let mut input = PhysicalPlan::new(SecondaryIndexScan {
        meta: PhysicalPlanMeta::new("SecondaryIndexScan"),
        plan,
    });
    if layout.shuffle {
        input = PhysicalPlan::new(Exchange {
            meta: PhysicalPlanMeta::new("Exchange"),
            input,
            kind: FragmentKind::GlobalShuffle,
            keys: vec![],
            allow_adjust_parallelism: false,
            ignore_exchange: false,
        });
    }
    let mut root = PhysicalPlan::new(SecondaryIndexWrite {
        meta: PhysicalPlanMeta::new("SecondaryIndexWrite"),
        input,
        layout: layout.clone(),
    });
    if layout.nodes.len() > 1 {
        root = Exchange::merge(root);
    }
    root.adjust_plan_id(&mut 0);
    let mut build = build_query_pipeline_without_render_result_set(ctx, &root).await?;
    let reports = Arc::new(Mutex::new(vec![]));
    build.main_pipeline.add_sink(|input| {
        Ok(ProcessorPtr::create(Sinker::create(
            input,
            Collect(reports.clone()),
        )))
    })?;
    execute_pipeline(ctx, build).await?;
    layout.finish(std::mem::take(&mut *reports.lock()))
}

struct Collect(Arc<Mutex<Vec<DataBlock>>>);

impl Sink for Collect {
    const NAME: &'static str = "SecondaryIndexReports";

    fn consume(&mut self, block: DataBlock) -> Result<()> {
        self.0.lock().push(block);
        Ok(())
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct SecondaryIndexScan {
    meta: PhysicalPlanMeta,
    pub plan: BulkPlan,
}

#[typetag::serde]
impl IPhysicalPlan for SecondaryIndexScan {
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
        Ok(bulk::posting_schema())
    }

    fn derive(&self, children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert!(children.is_empty());
        PhysicalPlan::new(self.clone())
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let ctx = &builder.ctx;
        let table = ctx.build_table_by_table_info(&self.plan.layout.table, None)?;
        if self.plan.layout.shuffle {
            builder.exchange_injector = Arc::new(PostingExchange(self.plan.layout.clone()));
        }
        self.plan.build_scan(
            ctx.clone(),
            table,
            SortSpillerImpl::new(ctx.clone())?,
            &mut builder.main_pipeline,
        )
    }
}

struct PostingExchange(Arc<BulkLayout>);

impl ExchangeInjector for PostingExchange {
    fn flight_scatter(
        &self,
        ctx: &Arc<QueryContext>,
        exchange: &DataExchange,
    ) -> Result<Arc<Box<dyn FlightScatter>>> {
        let DataExchange::GlobalShuffleExchange(ex) = exchange else {
            return Err(ErrorCode::Internal("Expected a posting range exchange"));
        };
        // Flight's destination order is independent of the range order.
        let mut offsets = vec![None; self.0.nodes.len()];
        let mut size = 0;
        for (id, channels) in &ex.destination_channels {
            let part = self.0.partition(id)?;
            if channels.is_empty() || offsets[part].replace((size, channels.len())).is_some() {
                return Err(ErrorCode::Internal("Invalid posting exchange destination"));
            }
            size += channels.len();
        }
        let channels = offsets
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| ErrorCode::Internal("Missing posting exchange destination"))?;
        Ok(Arc::new(Box::new(PostingScatter {
            layout: self.0.clone(),
            local: self.0.partition(&ctx.get_cluster().local_id)?,
            channels,
            next: AtomicUsize::new(0),
            size,
        })))
    }

    fn exchange_sorting(&self) -> Option<Arc<dyn ExchangeSorting>> {
        None
    }
}

struct PostingScatter {
    layout: Arc<BulkLayout>,
    local: usize,
    channels: Vec<(usize, usize)>,
    next: AtomicUsize,
    size: usize,
}

impl PostingScatter {
    fn routes(&self, data: &DataBlock) -> Result<Vec<u64>> {
        let keys = bulk::binary(data, 0)?;
        // The combiner emits distinct keys in order. Route whole contiguous
        // intervals, rotating channels between batches rather than rows.
        let batch = self.next.fetch_add(1, Ordering::Relaxed);
        let mut routes = Vec::with_capacity(keys.len());
        for (partition, end) in self.layout.ranges(&keys, self.local) {
            let (start, len) = self.channels[partition];
            routes.resize(end, (start + batch % len) as u64);
        }
        Ok(routes)
    }
}

impl FlightScatter for PostingScatter {
    fn name(&self) -> &'static str {
        "SecondaryIndexScatter"
    }

    fn execute(&self, block: DataBlock) -> Result<Vec<DataBlock>> {
        DataBlock::scatter(&block, &self.routes(&block)?, self.size)
    }

    fn scatter_indices(&self, block: &DataBlock) -> Result<Option<Vec<u64>>> {
        self.routes(block).map(Some)
    }
}

/// Flight can coalesce several sorted fragments. Find their natural
/// boundaries in one pass instead of sorting or gathering the rows again.
struct PostingRuns;

impl AccumulatingTransform for PostingRuns {
    const NAME: &'static str = "SecondaryIndexPostingRuns";

    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        let keys = bulk::binary(&block, 0)?;
        let mut runs = Vec::new();
        let mut start = 0;
        for i in 1..keys.len() {
            if keys.value(i) < keys.value(i - 1) {
                runs.push(block.slice(start..i));
                start = i;
            }
        }
        if start == 0 {
            return Ok(vec![block]);
        }
        runs.push(block.slice(start..keys.len()));
        Ok(runs)
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct SecondaryIndexWrite {
    meta: PhysicalPlanMeta,
    input: PhysicalPlan,
    layout: Arc<BulkLayout>,
}

#[typetag::serde]
impl IPhysicalPlan for SecondaryIndexWrite {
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
        Ok(bulk::report_schema())
    }

    fn children(&self) -> Box<dyn Iterator<Item = &'_ PhysicalPlan> + '_> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut(&mut self) -> Box<dyn Iterator<Item = &'_ mut PhysicalPlan> + '_> {
        Box::new(std::iter::once(&mut self.input))
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        PhysicalPlan::new(Self {
            input: children.remove(0),
            ..self.clone()
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;
        let ctx = builder.ctx.clone();
        let table = ctx.build_table_by_table_info(&self.layout.table, None)?;
        let pipeline = &mut builder.main_pipeline;
        if self.layout.shuffle {
            pipeline.add_accumulating_transformer(|| PostingRuns);
        }
        SortPipelineBuilder::create(
            ctx.clone(),
            bulk::posting_schema(),
            Arc::new([SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: true,
            }]),
            None,
            false,
        )?
        .with_block_size_hit(65536)
        .build_merge_sort_pipeline(pipeline, false, false)?;
        self.layout.build_writer(ctx, table, pipeline)
    }
}
