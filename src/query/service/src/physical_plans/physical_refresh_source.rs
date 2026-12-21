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
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline::sources::PrefetchAsyncSourcer;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::VirtualColumnBuilder;
use databend_common_storages_fuse::operations::BuildVirtualColumnTransform;
use databend_common_storages_fuse::operations::IndexRefreshPartSource;
use databend_common_storages_fuse::operations::MutationLogEntry;
use databend_common_storages_fuse::operations::VirtualColumnRefreshPartInfo;
use databend_common_storages_fuse::operations::VirtualColumnRefreshSource;
use databend_common_storages_fuse::operations::WriteVirtualColumnTransform;
use databend_common_storages_fuse::operations::virtual_column_source_fields;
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
use crate::sessions::TableContextProgress;

/// Block-level maintenance refresh flavor executed by [`RefreshSource`].
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub enum RefreshKind {
    VirtualColumn {
        segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
        #[serde(skip, default)]
        presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
        #[serde(default)]
        table_meta_timestamps: Option<TableMetaTimestamps>,
    },
    TableIndex {
        /// Sorted active index names aligned with `IndexRefreshPartInfo::missing`.
        index_names: Vec<String>,
        table_meta_timestamps: TableMetaTimestamps,
    },
    StoredColumn {
        table_meta_timestamps: TableMetaTimestamps,
    },
}

/// Unified distributed source for block-level Fuse refresh operations
/// (`REFRESH VIRTUAL COLUMN` and `REFRESH <type> INDEX`).
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct RefreshSource {
    pub meta: PhysicalPlanMeta,
    pub parts: Partitions,
    pub table_info: TableInfo,
    pub kind: RefreshKind,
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
}

/// Builds the shared local/distributed `RefreshSource -> [Exchange(Merge)] -> CommitSink`
/// physical plan used by `REFRESH VIRTUAL COLUMN`, `REFRESH <type> INDEX`, and
/// `REFRESH STORED COLUMN`.
pub fn build_refresh_physical_plan(
    ctx: &Arc<QueryContext>,
    fuse_table: &FuseTable,
    snapshot: Arc<TableSnapshot>,
    parts: Partitions,
    kind: RefreshKind,
    commit_spec: RefreshCommitSpec,
    table_meta_timestamps: TableMetaTimestamps,
) -> Result<PhysicalPlan> {
    let table_info = fuse_table.get_table_info().clone();
    let is_distributed = should_distribute_refresh(
        !ctx.get_cluster().is_empty(),
        parts.len(),
        &commit_spec.expected_indexes,
    );

    let mut root = PhysicalPlan::new(RefreshSource {
        meta: PhysicalPlanMeta::new("RefreshSource"),
        parts,
        table_info: table_info.clone(),
        kind,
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
        match &self.kind {
            RefreshKind::VirtualColumn {
                segment_layouts, ..
            } => f
                .debug_struct("RefreshSource")
                .field("kind", &"VirtualColumn")
                .field("parts", &self.parts.len())
                .field("segments", &segment_layouts.len())
                .finish(),
            RefreshKind::TableIndex { index_names, .. } => f
                .debug_struct("RefreshSource")
                .field("kind", &"TableIndex")
                .field("parts", &self.parts.len())
                .field("indexes", index_names)
                .finish(),
            RefreshKind::StoredColumn { .. } => f
                .debug_struct("RefreshSource")
                .field("kind", &"StoredColumn")
                .field("parts", &self.parts.len())
                .finish(),
        }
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
            if let RefreshKind::VirtualColumn {
                presampled_blocks, ..
            } = &self.kind
            {
                presampled_blocks.lock().clear();
            }
            return builder.main_pipeline.add_source(EmptySource::create, 1);
        }

        let total_blocks = self.parts.len();
        builder.ctx.set_partitions(self.parts.clone())?;

        match &self.kind {
            RefreshKind::VirtualColumn {
                segment_layouts,
                presampled_blocks,
                table_meta_timestamps,
            } => {
                // Release sampled blocks reshuffled to remote nodes immediately before Stage 1.
                retain_local_presampled_blocks(presampled_blocks, &self.parts);

                let max_threads = (builder.settings.get_max_threads()? as usize)
                    .min(total_blocks)
                    .max(1);
                let (source_schema, field_indices) =
                    virtual_column_source_fields(&fuse_table.schema());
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
                let segment_layouts = Arc::new(segment_layouts.clone());
                let processed = Arc::new(AtomicUsize::new(0));

                // Stage 1 (Async I/O): prefetch compressed source Parquet column chunks.
                builder.main_pipeline.add_source(
                    |output| {
                        let source = VirtualColumnRefreshSource::create(
                            builder.ctx.clone(),
                            block_reader.clone(),
                            presampled_blocks.clone(),
                            1,
                        );
                        PrefetchAsyncSourcer::create(
                            builder.ctx.get_scan_progress(),
                            output,
                            source,
                        )
                    },
                    max_threads,
                )?;
                // Stage 2 (Sync CPU): decompress + zero-copy virtual-column Parquet build.
                let location_generator = fuse_table.meta_location_generator().clone();
                let table_meta_timestamps = *table_meta_timestamps;
                builder.main_pipeline.add_block_meta_transformer(|| {
                    BuildVirtualColumnTransform::create(
                        builder.ctx.clone(),
                        block_reader.clone(),
                        write_settings.storage_format,
                        write_settings.clone(),
                        builder_template.clone(),
                        segment_layouts.clone(),
                        location_generator.clone(),
                        table_meta_timestamps,
                    )
                });
                // Stage 3 (Async I/O): upload `_vb_v2` sidecars and emit `MutationLogs`.
                builder.main_pipeline.add_async_transformer(|| {
                    WriteVirtualColumnTransform::create(
                        operator.clone(),
                        processed.clone(),
                        total_blocks,
                    )
                });
            }
            RefreshKind::TableIndex {
                index_names,
                table_meta_timestamps,
            } => {
                fuse_table.build_table_index_refresh_pipeline(
                    builder.ctx.clone(),
                    index_names,
                    *table_meta_timestamps,
                    IndexRefreshPartSource::CtxPartitions(builder.ctx.clone()),
                    total_blocks,
                    &mut builder.main_pipeline,
                )?;
            }
            RefreshKind::StoredColumn {
                table_meta_timestamps,
            } => {
                fuse_table.build_stored_column_refresh_pipeline(
                    builder.ctx.clone(),
                    *table_meta_timestamps,
                    total_blocks,
                    &mut builder.main_pipeline,
                )?;
            }
        }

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
    use databend_common_storages_fuse::operations::IndexRefreshPartInfo;
    use databend_storages_common_table_meta::meta::BlockMeta;
    use databend_storages_common_table_meta::meta::Compression;

    use super::*;
    use crate::physical_plans::PhysicalPlanCast;

    fn mk_block_meta(loc: &str) -> Arc<BlockMeta> {
        Arc::new(BlockMeta::new(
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
        ))
    }

    fn mk_vc_part(seg: usize, blk: usize, loc: &str) -> databend_common_catalog::plan::PartInfoPtr {
        VirtualColumnRefreshPartInfo::create(
            BlockMetaIndex {
                segment_idx: seg,
                block_idx: blk,
            },
            mk_block_meta(loc),
        )
    }

    fn mk_index_part(
        seg: usize,
        blk: usize,
        loc: &str,
        missing: Vec<u16>,
    ) -> databend_common_catalog::plan::PartInfoPtr {
        IndexRefreshPartInfo::create(
            BlockMetaIndex {
                segment_idx: seg,
                block_idx: blk,
            },
            mk_block_meta(loc),
            missing,
        )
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
        // Simulate Coordinator keeping only even-indexed partitions after 2-node reshuffle.
        let local_parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            mk_vc_part(0, 0, "1/b/b0.parquet"),
            mk_vc_part(0, 2, "1/b/b2.parquet"),
        ]);
        retain_local_presampled_blocks(&presampled, &local_parts);

        let guard = presampled.lock();
        assert_eq!(guard.len(), 2);
        assert!(guard.contains_key("1/b/b0.parquet"));
        assert!(guard.contains_key("1/b/b2.parquet"));
    }

    #[test]
    fn test_refresh_source_flight_serde_roundtrip_and_reshuffle() {
        let all_parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            mk_vc_part(0, 0, "1/b/b0.parquet"),
            mk_vc_part(0, 1, "1/b/b1.parquet"),
            mk_vc_part(1, 0, "1/b/b2.parquet"),
            mk_vc_part(1, 1, "1/b/b3.parquet"),
        ]);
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
            kind: RefreshKind::VirtualColumn {
                segment_layouts: layouts,
                presampled_blocks: Arc::new(Mutex::new(HashMap::from([(
                    "1/b/b0.parquet".to_string(),
                    DataBlock::empty(),
                )]))),
                table_meta_timestamps: Some(TableMetaTimestamps::new(
                    None,
                    chrono::Duration::hours(1),
                )),
            },
        });

        let wire = serde_json::to_vec(&plan).unwrap();
        let remote_plan: PhysicalPlan = serde_json::from_slice(&wire).unwrap();
        let remote = RefreshSource::from_physical_plan(&remote_plan).unwrap();
        assert_eq!(remote.parts.len(), 2);
        match &remote.kind {
            RefreshKind::VirtualColumn {
                segment_layouts,
                presampled_blocks,
                table_meta_timestamps,
            } => {
                assert_eq!(segment_layouts[&0].direct_paths[0].path, "price");
                // `#[serde(skip, default)]` ensures presampled blocks are never serialized over Flight.
                assert!(presampled_blocks.lock().is_empty());
                assert!(table_meta_timestamps.is_some());
            }
            _ => panic!("expected VirtualColumn kind"),
        }
    }

    #[test]
    fn test_table_index_refresh_source_flight_serde_roundtrip_and_reshuffle() {
        let all_parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            mk_index_part(0, 0, "1/b/b0.parquet", vec![0]),
            mk_index_part(0, 1, "1/b/b1.parquet", vec![0, 1]),
            mk_index_part(1, 0, "1/b/b2.parquet", vec![1]),
            mk_index_part(1, 1, "1/b/b3.parquet", vec![0]),
        ]);
        let reshuffled = all_parts
            .reshuffle(vec![mk_node("node-1"), mk_node("node-2")])
            .unwrap();
        assert_eq!(reshuffled["node-1"].len(), 2);
        assert_eq!(reshuffled["node-2"].len(), 2);

        let timestamps = TableMetaTimestamps::new(None, chrono::Duration::zero());
        let plan = PhysicalPlan::new(RefreshSource {
            meta: PhysicalPlanMeta::new("RefreshSource"),
            parts: reshuffled["node-2"].clone(),
            table_info: TableInfo::default(),
            kind: RefreshKind::TableIndex {
                index_names: vec!["inv0".to_string(), "vec0".to_string()],
                table_meta_timestamps: timestamps,
            },
        });

        let wire = serde_json::to_vec(&plan).unwrap();
        let remote_plan: PhysicalPlan = serde_json::from_slice(&wire).unwrap();
        let remote = RefreshSource::from_physical_plan(&remote_plan).unwrap();
        assert_eq!(remote.parts.len(), 2);
        match &remote.kind {
            RefreshKind::TableIndex {
                index_names,
                table_meta_timestamps,
            } => {
                assert_eq!(index_names, &vec!["inv0".to_string(), "vec0".to_string()]);
                assert_eq!(
                    table_meta_timestamps.segment_block_timestamp,
                    timestamps.segment_block_timestamp
                );
                assert_eq!(
                    table_meta_timestamps.snapshot_timestamp,
                    timestamps.snapshot_timestamp
                );
            }
            _ => panic!("expected TableIndex kind"),
        }
        for part in &remote.parts.partitions {
            let info = IndexRefreshPartInfo::from_part(part).unwrap();
            assert!(!info.missing.is_empty());
        }
    }

    #[test]
    fn test_stored_column_refresh_source_flight_serde_roundtrip_and_reshuffle() {
        use databend_common_storages_fuse::operations::StoredColumnRefreshPartInfo;
        let mk = |b,
                  target_column_ids,
                  coalesce_column_ids,
                  flag|
         -> databend_common_catalog::plan::PartInfoPtr {
            Arc::new(Box::new(StoredColumnRefreshPartInfo {
                index: BlockMetaIndex {
                    segment_idx: 0,
                    block_idx: b,
                },
                block_meta: mk_block_meta(&format!("1/b/b{b}.parquet")),
                target_column_ids,
                coalesce_column_ids,
                materialize_stream_origin: flag,
            }))
        };
        let parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            mk(0, vec![10, 11], vec![], false),
            mk(1, vec![10], vec![9], true),
        ])
        .reshuffle(vec![mk_node("node-1"), mk_node("node-2")])
        .unwrap();
        assert_eq!((parts["node-1"].len(), parts["node-2"].len()), (1, 1));
        let ts = TableMetaTimestamps::new(None, chrono::Duration::zero());
        let plan = PhysicalPlan::new(RefreshSource {
            meta: PhysicalPlanMeta::new("RefreshSource"),
            parts: parts["node-2"].clone(),
            table_info: TableInfo::default(),
            kind: RefreshKind::StoredColumn {
                table_meta_timestamps: ts,
            },
        });
        let wire = serde_json::to_vec(&plan).unwrap();
        let remote_plan: PhysicalPlan = serde_json::from_slice(&wire).unwrap();
        let remote = RefreshSource::from_physical_plan(&remote_plan).unwrap();
        assert!(matches!(
            remote.kind,
            RefreshKind::StoredColumn { table_meta_timestamps: t }
                if t.segment_block_timestamp == ts.segment_block_timestamp
        ));
        let info = StoredColumnRefreshPartInfo::from_part(&remote.parts.partitions[0]).unwrap();
        assert_eq!(
            (&info.target_column_ids, &info.coalesce_column_ids),
            (&vec![10], &vec![9])
        );
        assert!(info.materialize_stream_origin);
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
