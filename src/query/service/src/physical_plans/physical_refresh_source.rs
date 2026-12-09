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
use std::collections::HashSet;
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
use databend_common_storages_fuse::operations::VirtualColumnRefreshPartInfo;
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
pub struct RefreshSource {
    pub meta: PhysicalPlanMeta,
    pub parts: Partitions,
    pub table_info: TableInfo,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    #[serde(skip, default)]
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
}

impl std::fmt::Debug for RefreshSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RefreshSource")
            .field("parts", &self.parts.len())
            .field("segments", &self.segment_layouts.len())
            .finish()
    }
}

#[typetag::serde]
impl IPhysicalPlan for RefreshSource {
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
            self.presampled_blocks.lock().clear();
            return builder.main_pipeline.add_source(EmptySource::create, 1);
        }

        // Release sampled blocks reshuffled to remote nodes immediately before Stage 1.
        retain_local_presampled_blocks(&self.presampled_blocks, &self.parts);

        let total_blocks = self.parts.len();
        let max_threads = (builder.settings.get_max_threads()? as usize)
            .min(total_blocks)
            .max(1);
        builder.ctx.set_partitions(self.parts.clone())?;

        let (source_schema, field_indices) = virtual_column_source_fields(&fuse_table.schema());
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
        let operator = fuse_table.get_operator();
        let segment_layouts = Arc::new(self.segment_layouts.clone());
        let processed = Arc::new(AtomicUsize::new(0));

        // Stage 1 (Async I/O): prefetch compressed source Parquet column chunks.
        builder.main_pipeline.add_source(
            |output| {
                let source = VirtualColumnRefreshSource::create(
                    builder.ctx.clone(),
                    block_reader.clone(),
                    self.presampled_blocks.clone(),
                    1,
                );
                PrefetchAsyncSourcer::create(builder.ctx.get_scan_progress(), output, source)
            },
            max_threads,
        )?;
        // Stage 2 (Sync CPU): decompress + zero-copy virtual-column Parquet build.
        builder.main_pipeline.add_block_meta_transformer(|| {
            BuildVirtualColumnTransform::create(
                builder.ctx.clone(),
                block_reader.clone(),
                write_settings.storage_format,
                write_settings.clone(),
                builder_template.clone(),
                segment_layouts.clone(),
            )
        });
        // Stage 3 (Async I/O): upload `_vb_v2` sidecars and emit `MutationLogs`.
        builder.main_pipeline.add_async_transformer(|| {
            WriteVirtualColumnTransform::create(operator.clone(), processed.clone(), total_blocks)
        });
        // Collapse local lanes before Exchange(Merge) / CommitSink for 1:1 fairness.
        builder.main_pipeline.try_resize(1)
    }
}

fn retain_local_presampled_blocks(
    presampled_blocks: &Mutex<HashMap<String, DataBlock>>,
    local_parts: &Partitions,
) {
    let mut presampled = presampled_blocks.lock();
    if !presampled.is_empty() {
        let local_locs: HashSet<&str> = local_parts
            .partitions
            .iter()
            .filter_map(|p| {
                VirtualColumnRefreshPartInfo::from_part(p)
                    .ok()
                    .map(|info| info.block_meta.location.0.as_str())
            })
            .collect();
        presampled.retain(|loc, _| local_locs.contains(loc.as_str()));
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::PartitionsShuffleKind;
    use databend_common_catalog::plan::VirtualColumnPath;
    use databend_common_storages_fuse::operations::BlockMetaIndex;
    use databend_storages_common_table_meta::meta::BlockMeta;
    use databend_storages_common_table_meta::meta::Compression;

    use super::*;
    use crate::physical_plans::PhysicalPlanCast;

    fn mk_part(seg: usize, blk: usize, loc: &str) -> databend_common_catalog::plan::PartInfoPtr {
        let bm = BlockMeta::new(
            10,
            1,
            1,
            HashMap::new(),
            HashMap::new(),
            None,
            (loc.to_string(), 0),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Lz4,
            None,
        );
        VirtualColumnRefreshPartInfo::create(
            BlockMetaIndex {
                segment_idx: seg,
                block_idx: blk,
            },
            Arc::new(bm),
        )
    }

    #[test]
    fn test_retain_local_presampled_blocks_releases_remote_worker_entries() {
        let presampled = Arc::new(Mutex::new(HashMap::from([
            ("1/b/b0.parquet".to_string(), DataBlock::empty()),
            ("1/b/b1.parquet".to_string(), DataBlock::empty()),
            ("1/b/b2.parquet".to_string(), DataBlock::empty()),
            ("1/b/b3.parquet".to_string(), DataBlock::empty()),
        ])));
        // Simulate Coordinator keeping only even-indexed partitions after 2-node reshuffle.
        let local_parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            mk_part(0, 0, "1/b/b0.parquet"),
            mk_part(0, 2, "1/b/b2.parquet"),
        ]);
        retain_local_presampled_blocks(&presampled, &local_parts);

        let guard = presampled.lock();
        assert_eq!(guard.len(), 2);
        assert!(guard.contains_key("1/b/b0.parquet"));
        assert!(guard.contains_key("1/b/b2.parquet"));
    }

    #[test]
    fn test_refresh_source_flight_serde_roundtrip_and_reshuffle() {
        use databend_meta_client::types::NodeInfo;

        let all_parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            mk_part(0, 0, "1/b/b0.parquet"),
            mk_part(0, 1, "1/b/b1.parquet"),
            mk_part(1, 0, "1/b/b2.parquet"),
            mk_part(1, 1, "1/b/b3.parquet"),
        ]);
        let mk_node = |id: &str| {
            Arc::new(NodeInfo::create(
                id.to_string(),
                String::new(),
                "127.0.0.1:9090".to_string(),
                String::new(),
                String::new(),
                String::new(),
                String::new(),
            ))
        };
        let reshuffled = all_parts
            .reshuffle(vec![mk_node("node-1"), mk_node("node-2")])
            .unwrap();
        assert_eq!(reshuffled.len(), 2);
        assert_eq!(reshuffled["node-1"].len(), 2);
        assert_eq!(reshuffled["node-2"].len(), 2);
        let locs_1: HashSet<_> = reshuffled["node-1"]
            .partitions
            .iter()
            .map(|p| {
                VirtualColumnRefreshPartInfo::from_part(p)
                    .unwrap()
                    .block_meta
                    .location
                    .0
                    .clone()
            })
            .collect();
        let locs_2: HashSet<_> = reshuffled["node-2"]
            .partitions
            .iter()
            .map(|p| {
                VirtualColumnRefreshPartInfo::from_part(p)
                    .unwrap()
                    .block_meta
                    .location
                    .0
                    .clone()
            })
            .collect();
        assert_eq!(locs_1.len(), 2);
        assert_eq!(locs_2.len(), 2);
        assert!(locs_1.is_disjoint(&locs_2));

        let layouts = HashMap::from([(
            0usize,
            Arc::new(VirtualColumnLayout {
                direct_paths: vec![VirtualColumnPath {
                    source_column_id: 2,
                    path: "price".to_string(),
                }],
            }),
        )]);
        let plan = PhysicalPlan::new(RefreshSource {
            meta: PhysicalPlanMeta::new("RefreshSource"),
            parts: reshuffled["node-2"].clone(),
            table_info: TableInfo::default(),
            segment_layouts: layouts,
            presampled_blocks: Arc::new(Mutex::new(HashMap::from([(
                "1/b/b0.parquet".to_string(),
                DataBlock::empty(),
            )]))),
        });

        let wire = serde_json::to_vec(&plan).unwrap();
        let remote_plan: PhysicalPlan = serde_json::from_slice(&wire).unwrap();
        let remote = RefreshSource::from_physical_plan(&remote_plan).unwrap();
        assert_eq!(remote.parts.len(), 2);
        assert_eq!(remote.segment_layouts[&0].direct_paths[0].path, "price");
        // `#[serde(skip, default)]` must ensure presampled blocks are never serialized over Flight.
        assert!(remote.presampled_blocks.lock().is_empty());
    }
}
