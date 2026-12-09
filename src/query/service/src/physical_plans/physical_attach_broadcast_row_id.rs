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

use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::types::*;
use databend_common_expression::*;

use crate::clusters::ClusterHelper;
use crate::physical_plans::physical_plan::*;
use crate::sessions::*;

pub const BROADCAST_ROW_ID_COL_NAME: &str = "__broadcast_row_id";
pub fn compute_local_node_rank_and_count(ctx: &QueryContext) -> (usize, usize) {
    let c = ctx.get_cluster();
    let mut ids: Vec<_> = c.get_nodes().into_iter().map(|n| n.id.clone()).collect();
    ids.sort();
    ids.dedup();
    let rank = ids.iter().position(|id| id == &c.local_id()).unwrap_or(0);
    (rank, ids.len().max(1))
}
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct AttachBroadcastRowId {
    pub meta: PhysicalPlanMeta,
    pub input: PhysicalPlan,
}
#[typetag::serde]
impl IPhysicalPlan for AttachBroadcastRowId {
    fn as_any(&self) -> &dyn std::any::Any {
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
        let mut fs = self.input.output_schema()?.fields().clone();
        let ty = DataType::Number(NumberDataType::UInt64);
        fs.push(DataField::new(BROADCAST_ROW_ID_COL_NAME, ty));
        Ok(DataSchemaRefExt::create(fs))
    }
    fn children<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&self.input))
    }
    fn children_mut<'a>(&'a mut self) -> Box<dyn Iterator<Item = &'a mut PhysicalPlan> + 'a> {
        Box::new(std::iter::once(&mut self.input))
    }
    #[recursive::recursive]
    fn try_find_single_data_source(
        &self,
    ) -> Option<&databend_common_catalog::plan::DataSourcePlan> {
        self.input.try_find_single_data_source()
    }
    fn derive(&self, mut ch: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert_eq!(ch.len(), 1);
        let (meta, input) = (self.meta.clone(), ch.pop().unwrap());
        PhysicalPlan::new(Self { meta, input })
    }
    fn build_pipeline2(&self, b: &mut crate::pipelines::PipelineBuilder) -> Result<()> {
        self.input.build_pipeline(b)?;
        let prefix = (compute_local_node_rank_and_count(&b.ctx).0 as u64) << 48;
        let ctr = Arc::new(std::sync::atomic::AtomicU64::new(0));
        b.main_pipeline.add_transform(move |i, o| {
            let t = TransformAttachBroadcastRowId(prefix, ctr.clone());
            let tf = databend_common_pipeline_transforms::Transformer::create(i, o, t);
            Ok(databend_common_pipeline::core::ProcessorPtr::create(tf))
        })
    }
}
struct TransformAttachBroadcastRowId(u64, Arc<std::sync::atomic::AtomicU64>);
impl databend_common_pipeline_transforms::Transform for TransformAttachBroadcastRowId {
    const NAME: &'static str = "AttachBroadcastRowId";
    fn transform(&mut self, mut block: DataBlock) -> Result<DataBlock> {
        let n = block.num_rows() as u64;
        let base = self.1.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        let ids: Vec<u64> = (0..n).map(|i| self.0 | (base + i)).collect();
        block.add_entry(Column::Number(NumberColumn::UInt64(ids.into())).into());
        Ok(block)
    }
}
