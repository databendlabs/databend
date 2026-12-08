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
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use databend_common_catalog::plan::DataSourcePlan;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::Transform;
use databend_common_pipeline_transforms::Transformer;

use crate::clusters::ClusterHelper;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;

pub const BROADCAST_ROW_ID_COL_NAME: &str = "__broadcast_row_id";

/// Compute this executor's deterministic rank `0..num_nodes` in sorted cluster node order.
pub fn compute_local_node_rank_and_count(ctx: &QueryContext) -> (usize, usize) {
    let cluster = ctx.get_cluster();
    let local_id = cluster.local_id();
    let mut node_ids: Vec<String> = cluster
        .get_nodes()
        .into_iter()
        .map(|n| n.id.clone())
        .collect();
    if node_ids.is_empty() {
        return (0, 1);
    }
    node_ids.sort();
    node_ids.dedup();
    let count = node_ids.len().max(1);
    let rank = node_ids.iter().position(|id| id == &local_id).unwrap_or(0);
    (rank, count)
}

/// Appends a globally unique `UInt64` `__broadcast_row_id` column (`(node_rank << 48) | seq`)
/// to each build-side row immediately before `Exchange(Broadcast)` for distributed broadcast
/// `RIGHT OUTER` / `RIGHT ANTI` / `RIGHT SEMI` joins.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct AttachBroadcastRowId {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
}

#[typetag::serde]
impl IPhysicalPlan for AttachBroadcastRowId {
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
        let mut fields = self.input.output_schema()?.fields().clone();
        fields.push(DataField::new(
            BROADCAST_ROW_ID_COL_NAME,
            DataType::Number(NumberDataType::UInt64),
        ));
        Ok(DataSchemaRefExt::create(fields))
    }

    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }

    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }

    #[recursive::recursive]
    fn try_find_single_data_source(&self) -> Option<&DataSourcePlan> {
        self.input.try_find_single_data_source()
    }

    fn derive(&self, mut children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(children.len(), 1);
        PhysicalPlan::new(AttachBroadcastRowId {
            meta: self.meta.clone(),
            input: children.pop().unwrap(),
        })
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(builder)?;
        let (node_rank, _) = compute_local_node_rank_and_count(&builder.ctx);
        let node_prefix = (node_rank as u64) << 48;
        let counter = Arc::new(AtomicU64::new(0));
        builder.main_pipeline.add_transform(move |input, output| {
            TransformAttachBroadcastRowId::create(input, output, node_prefix, counter.clone())
        })
    }
}

struct TransformAttachBroadcastRowId {
    node_prefix: u64,
    counter: Arc<AtomicU64>,
}

impl TransformAttachBroadcastRowId {
    fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        node_prefix: u64,
        counter: Arc<AtomicU64>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Transformer::create(
            input,
            output,
            Self {
                node_prefix,
                counter,
            },
        )))
    }
}

impl Transform for TransformAttachBroadcastRowId {
    const NAME: &'static str = "AttachBroadcastRowId";

    fn transform(&mut self, mut block: DataBlock) -> Result<DataBlock> {
        let num_rows = block.num_rows();
        let base = self.counter.fetch_add(num_rows as u64, Ordering::Relaxed);
        let mut ids = Vec::with_capacity(num_rows);
        for i in 0..num_rows as u64 {
            ids.push(self.node_prefix | (base + i));
        }
        let col = Column::Number(NumberColumn::UInt64(ids.into()));
        block.add_entry(BlockEntry::from(col));
        Ok(block)
    }
}
