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
use std::sync::atomic::AtomicUsize;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline::sources::PrefetchAsyncSourcer;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::VirtualColumnBuilder;
use databend_common_storages_fuse::operations::BuildVirtualColumnTransform;
use databend_common_storages_fuse::operations::VirtualColumnRefreshSource;
use databend_common_storages_fuse::operations::WriteVirtualColumnTransform;
use databend_common_storages_fuse::operations::virtual_column_source_fields;
use parking_lot::Mutex;

use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextProgress;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct SidecarRefreshSource {
    pub meta: PhysicalPlanMeta,
    pub parts: Partitions,
    pub table_info: TableInfo,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    #[serde(skip, default)]
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
}

impl std::fmt::Debug for SidecarRefreshSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SidecarRefreshSource")
            .field("meta", &self.meta)
            .field("parts", &self.parts.len())
            .field("segments", &self.segment_layouts.len())
            .finish()
    }
}

#[typetag::serde]
impl IPhysicalPlan for SidecarRefreshSource {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    fn derive(&self, children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert!(children.is_empty());
        PhysicalPlan::new(self.clone())
    }

    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let fuse_table = FuseTable::try_from_table(table.as_ref())?;

        if self.parts.is_empty() {
            return builder.main_pipeline.add_source(EmptySource::create, 1);
        }

        let total_blocks = self.parts.len();
        let max_threads = (builder.settings.get_max_threads()? as usize)
            .min(total_blocks)
            .max(1);
        builder.ctx.set_partitions(self.parts.clone())?;

        let table_schema = fuse_table.schema();
        let (source_schema, field_indices) = virtual_column_source_fields(&table_schema);
        let builder_template = VirtualColumnBuilder::try_create(
            source_schema,
            fuse_table.virtual_column_layout_policy(),
        )?;
        let block_reader = fuse_table.create_block_reader(
            builder.ctx.clone(),
            Projection::Columns(field_indices),
            CachePolicy::READ_ONLY,
        )?;
        let write_settings = fuse_table.get_write_settings();
        let storage_format = write_settings.storage_format;
        let operator = fuse_table.get_operator();
        let segment_layouts = Arc::new(self.segment_layouts.clone());
        let presampled = self.presampled_blocks.clone();
        let processed = Arc::new(AtomicUsize::new(0));

        // Stage 1 (Async I/O): prefetch compressed source Parquet column chunks.
        builder.main_pipeline.add_source(
            |output| {
                let source = VirtualColumnRefreshSource::create(
                    builder.ctx.clone(),
                    block_reader.clone(),
                    presampled.clone(),
                    1,
                );
                PrefetchAsyncSourcer::create(builder.ctx.get_scan_progress(), output, source)
            },
            max_threads,
        )?;

        // Stage 2 (Sync CPU): decompress source Parquet + build virtual-column Parquet zero-copy.
        builder.main_pipeline.add_block_meta_transformer(|| {
            BuildVirtualColumnTransform::create(
                builder.ctx.clone(),
                block_reader.clone(),
                storage_format,
                write_settings.clone(),
                builder_template.clone(),
                segment_layouts.clone(),
            )
        });

        // Stage 3 (Async I/O): upload `_vb_v2` sidecars and emit `MutationLogs`.
        builder.main_pipeline.add_async_transformer(|| {
            WriteVirtualColumnTransform::create(operator.clone(), processed.clone(), total_blocks)
        });

        Ok(())
    }
}
