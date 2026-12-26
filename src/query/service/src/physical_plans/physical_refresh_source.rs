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

use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::sources::EmptySource;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::MutationLogEntry;
use databend_common_storages_fuse::operations::RefreshCommitReceipt;
use databend_common_storages_fuse::operations::UnifiedRefreshPartInfo;
use databend_common_storages_fuse::operations::UnifiedRefreshPipelineParams;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use parking_lot::Mutex;

use crate::physical_plans::CommitSink;
use crate::physical_plans::CommitType;
use crate::physical_plans::Exchange;
use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextPartitionStats;

/// Unified execution payload serialized across cluster nodes for [`RefreshSource`].
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct RefreshSpec {
    /// Sorted active index names aligned with `UnifiedRefreshPartInfo::missing_indexes`.
    pub index_names: Vec<String>,
    /// Per-segment adaptive virtual-column layouts when `_vb_v2` sidecars are co-scheduled.
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    /// Local presampled `DataBlock`s from layout discovery (never serialized over Flight).
    #[serde(skip, default)]
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    pub table_meta_timestamps: TableMetaTimestamps,
}

/// Unified distributed source for single-pass block-level Fuse refresh operations
/// (Stored Columns, Table Indexes, and Virtual Columns).
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct RefreshSource {
    pub meta: PhysicalPlanMeta,
    pub parts: Partitions,
    pub table_info: TableInfo,
    pub spec: RefreshSpec,
}

/// Whether a refresh plan can fan out across cluster workers.
///
/// NGRAM refresh rewrites fixed-path `_i_b/` files in place and only invalidates caches on the
/// writing node, so it stays local on the coordinator to prevent stale bloom-footer offsets.
fn should_distribute_refresh(
    cluster_non_empty: bool,
    part_count: usize,
    expected_indexes: &[TableIndex],
) -> bool {
    let has_in_place_ngram = expected_indexes
        .iter()
        .any(|idx| idx.index_type == TableIndexType::Ngram);
    !has_in_place_ngram && cluster_non_empty && part_count > 1
}

/// Coordinator-side commit metadata carried into [`CommitType::Refresh`].
#[derive(Clone, Debug, Default)]
pub struct RefreshCommitSpec {
    pub expected_indexes: Vec<TableIndex>,
    pub expected_stored_columns: Vec<(ColumnId, String)>,
    pub pre_resolved_mutations: Vec<MutationLogEntry>,
    pub commit_receipt: Option<RefreshCommitReceipt>,
}

/// Builds the unified local/distributed `RefreshSource -> [Exchange(Merge)] -> CommitSink`
/// physical plan used by all Fuse `REFRESH` operations.
pub fn build_refresh_physical_plan(
    ctx: &Arc<QueryContext>,
    fuse_table: &FuseTable,
    snapshot: Arc<TableSnapshot>,
    parts: Partitions,
    spec: RefreshSpec,
    commit_spec: RefreshCommitSpec,
) -> Result<PhysicalPlan> {
    let table_info = fuse_table.get_table_info().clone();
    let table_meta_timestamps = spec.table_meta_timestamps;
    let is_distributed = should_distribute_refresh(
        !ctx.get_cluster().is_empty(),
        parts.len(),
        &commit_spec.expected_indexes,
    );

    let mut root = PhysicalPlan::new(RefreshSource {
        meta: PhysicalPlanMeta::new("RefreshSource"),
        parts,
        table_info: table_info.clone(),
        spec,
    });
    if is_distributed {
        root = PhysicalPlan::new(Exchange {
            input: root,
            kind: FragmentKind::Merge,
            keys: vec![],
            allow_adjust_parallelism: true,
            ignore_exchange: false,
            meta: PhysicalPlanMeta::new("Exchange"),
        });
    }
    let mut commit_plan = PhysicalPlan::new(CommitSink {
        input: root,
        table_info,
        snapshot: Some(snapshot),
        commit_type: CommitType::Refresh {
            expected_indexes: commit_spec.expected_indexes,
            expected_stored_columns: commit_spec.expected_stored_columns,
            pre_resolved_mutations: commit_spec.pre_resolved_mutations,
            commit_receipt: commit_spec.commit_receipt,
        },
        update_stream_meta: vec![],
        recluster_info: None,
        table_meta_timestamps,
        meta: PhysicalPlanMeta::new("CommitSink"),
        expected_ttl: None,
    });
    commit_plan.adjust_plan_id(&mut 0);
    Ok(commit_plan)
}

impl std::fmt::Debug for RefreshSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RefreshSource")
            .field("parts", &self.parts.len())
            .field("indexes", &self.spec.index_names)
            .field("vc_segments", &self.spec.segment_layouts.len())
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
            self.spec.presampled_blocks.lock().clear();
            return builder.main_pipeline.add_source(EmptySource::create, 1);
        }

        // Release presampled blocks reshuffled to remote nodes immediately before execution.
        retain_local_presampled_blocks(&self.spec.presampled_blocks, &self.parts);

        let total_blocks = self.parts.len();
        builder.ctx.set_partitions(self.parts.clone())?;

        fuse_table.build_unified_refresh_pipeline(
            builder.ctx.clone(),
            UnifiedRefreshPipelineParams {
                index_names: self.spec.index_names.clone(),
                segment_layouts: self.spec.segment_layouts.clone(),
                presampled_blocks: self.spec.presampled_blocks.clone(),
                table_meta_timestamps: self.spec.table_meta_timestamps,
                total_blocks,
                local_parts: None,
            },
            &mut builder.main_pipeline,
        )?;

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
                UnifiedRefreshPartInfo::from_part(p)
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
    use databend_common_storages_fuse::operations::VirtualRefreshMode;
    use databend_storages_common_table_meta::meta::BlockMeta;
    use databend_storages_common_table_meta::meta::Compression;

    use super::*;
    use crate::physical_plans::PhysicalPlanCast;

    fn mk_block_meta(loc: &str) -> Arc<BlockMeta> {
        Arc::new(BlockMeta::new(
            10,
            1024,
            512,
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
        ))
    }

    fn mk_fused_part(
        seg: usize,
        blk: usize,
        loc: &str,
        stored_ids: Vec<ColumnId>,
        missing_indexes: Vec<u16>,
        virtual_mode: VirtualRefreshMode,
    ) -> databend_common_catalog::plan::PartInfoPtr {
        UnifiedRefreshPartInfo {
            index: BlockMetaIndex {
                segment_idx: seg,
                block_idx: blk,
            },
            block_meta: mk_block_meta(loc),
            stored_target_column_ids: stored_ids,
            stored_coalesce_column_ids: vec![],
            materialize_stream_origin: true,
            missing_indexes,
            virtual_mode,
        }
        .create()
    }

    fn mk_node(id: &str) -> Arc<databend_meta_client::types::NodeInfo> {
        Arc::new(databend_meta_client::types::NodeInfo::create(
            id.to_string(),
            String::new(),
            "127.0.0.1:9090".to_string(),
            String::new(),
            String::new(),
            String::new(),
            String::new(),
        ))
    }

    #[test]
    fn test_retain_local_presampled_blocks_releases_remote_worker_entries() {
        let presampled = Arc::new(Mutex::new(HashMap::from([
            ("1/b/b0.parquet".to_string(), DataBlock::empty()),
            ("1/b/b1.parquet".to_string(), DataBlock::empty()),
            ("1/b/b2.parquet".to_string(), DataBlock::empty()),
            ("1/b/b3.parquet".to_string(), DataBlock::empty()),
        ])));
        let local_parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            mk_fused_part(
                0,
                0,
                "1/b/b0.parquet",
                vec![10],
                vec![0],
                VirtualRefreshMode::BuildSidecar,
            ),
            mk_fused_part(
                0,
                2,
                "1/b/b2.parquet",
                vec![],
                vec![],
                VirtualRefreshMode::BuildSidecar,
            ),
        ]);
        retain_local_presampled_blocks(&presampled, &local_parts);

        let guard = presampled.lock();
        assert_eq!(guard.len(), 2);
        assert!(guard.contains_key("1/b/b0.parquet"));
        assert!(guard.contains_key("1/b/b2.parquet"));
    }

    #[test]
    fn test_unified_refresh_source_flight_serde_roundtrip_and_reshuffle() {
        let all_parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            mk_fused_part(
                0,
                0,
                "1/b/b0.parquet",
                vec![10, 11],
                vec![0, 1],
                VirtualRefreshMode::BuildSidecar,
            ),
            mk_fused_part(
                0,
                1,
                "1/b/b1.parquet",
                vec![10],
                vec![],
                VirtualRefreshMode::StampEmpty,
            ),
            mk_fused_part(
                1,
                0,
                "1/b/b2.parquet",
                vec![],
                vec![1],
                VirtualRefreshMode::None,
            ),
            mk_fused_part(
                1,
                1,
                "1/b/b3.parquet",
                vec![],
                vec![0],
                VirtualRefreshMode::BuildSidecar,
            ),
        ]);
        let reshuffled = all_parts
            .reshuffle(vec![mk_node("node-1"), mk_node("node-2")])
            .unwrap();
        assert_eq!(reshuffled.len(), 2);
        assert_eq!(reshuffled["node-1"].len(), 2);
        assert_eq!(reshuffled["node-2"].len(), 2);

        let layouts = HashMap::from([(
            0usize,
            Arc::new(VirtualColumnLayout {
                direct_paths: vec![VirtualColumnPath {
                    source_column_id: 2,
                    path: "price".to_string(),
                }],
            }),
        )]);
        let ts = TableMetaTimestamps::new(None, chrono::Duration::hours(1));
        let plan = PhysicalPlan::new(RefreshSource {
            meta: PhysicalPlanMeta::new("RefreshSource"),
            parts: reshuffled["node-2"].clone(),
            table_info: TableInfo::default(),
            spec: RefreshSpec {
                index_names: vec!["inv0".to_string(), "vec0".to_string()],
                segment_layouts: layouts,
                presampled_blocks: Arc::new(Mutex::new(HashMap::from([(
                    "1/b/b0.parquet".to_string(),
                    DataBlock::empty(),
                )]))),
                table_meta_timestamps: ts,
            },
        });

        let wire = serde_json::to_vec(&plan).unwrap();
        let remote_plan: PhysicalPlan = serde_json::from_slice(&wire).unwrap();
        let remote = RefreshSource::from_physical_plan(&remote_plan).unwrap();
        assert_eq!(remote.parts.len(), 2);
        assert_eq!(remote.spec.index_names, vec![
            "inv0".to_string(),
            "vec0".to_string()
        ]);
        assert_eq!(
            remote.spec.segment_layouts[&0].direct_paths[0].path,
            "price"
        );
        assert!(remote.spec.presampled_blocks.lock().is_empty());
        assert_eq!(
            remote.spec.table_meta_timestamps.segment_block_timestamp,
            ts.segment_block_timestamp
        );
        for p in &remote.parts.partitions {
            let info = UnifiedRefreshPartInfo::from_part(p).unwrap();
            assert!(info.materialize_stream_origin);
        }
    }

    #[test]
    fn test_should_distribute_refresh_keeps_in_place_ngram_local() {
        let mk = |index_type| TableIndex {
            name: "idx".to_string(),
            column_ids: vec![1],
            sync_creation: false,
            options: Default::default(),
            index_type,
            version: "v1".to_string(),
        };
        assert!(should_distribute_refresh(true, 4, &[]));
        assert!(should_distribute_refresh(true, 4, &[
            mk(TableIndexType::Inverted),
            mk(TableIndexType::Vector),
            mk(TableIndexType::Spatial)
        ]));
        assert!(!should_distribute_refresh(true, 4, &[mk(
            TableIndexType::Ngram
        )]));
        assert!(!should_distribute_refresh(true, 1, &[mk(
            TableIndexType::Inverted
        )]));
        assert!(!should_distribute_refresh(false, 4, &[mk(
            TableIndexType::Inverted
        )]));
    }
}
