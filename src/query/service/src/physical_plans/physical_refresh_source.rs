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
use std::collections::*;
use std::sync::Arc;

use databend_common_ast::ast::FormatTreeNode;
use databend_common_catalog::plan::*;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_meta_app::schema::*;
use databend_common_pipeline::sources::EmptySource;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::*;
use databend_storages_common_table_meta::meta::*;
use parking_lot::Mutex;

use crate::physical_plans::CommitSink;
use crate::physical_plans::format::FormatContext;
use crate::physical_plans::format::PhysicalFormat;
use crate::physical_plans::physical_plan::*;
use crate::physical_plans::*;
use crate::pipelines::PipelineBuilder;
use crate::sessions::*;

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct RefreshExplainInfo {
    pub segment_count: usize,
    pub exhausted_snapshot: bool,
    pub stored_blocks: u64,
    pub index_blocks: u64,
    pub virtual_blocks: u64,
    pub active_index_names: Vec<String>,
    pub stored_column_names: Vec<String>,
    pub pre_resolved_mutations: usize,
    pub execution_nodes: usize,
    pub distributed: bool,
    pub coordination: String,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct RefreshSpec {
    pub index_names: Vec<String>,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    #[serde(skip, default)]
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    pub table_meta_timestamps: TableMetaTimestamps,
    #[serde(default)]
    pub explain: RefreshExplainInfo,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct RefreshSource {
    pub meta: PhysicalPlanMeta,
    pub parts: Partitions,
    pub table_info: TableInfo,
    pub spec: RefreshSpec,
}

fn should_distribute_refresh(clustered: bool, part_count: usize, idxs: &[TableIndex]) -> bool {
    clustered && part_count > 1 && !idxs.iter().any(|i| i.index_type == TableIndexType::Ngram)
}

pub fn build_refresh_physical_plan(
    ctx: &Arc<QueryContext>,
    fuse_table: &FuseTable,
    p: PlannedUnifiedRefresh,
    commit_receipt: Option<RefreshCommitReceipt>,
) -> Result<PhysicalPlan> {
    let (table_info, ts) = (fuse_table.get_table_info().clone(), p.table_meta_timestamps);
    let cluster_nodes = ctx.get_cluster().nodes.len().max(1);
    let dist = should_distribute_refresh(
        !ctx.get_cluster().is_empty(),
        p.parts.len(),
        &p.active_indexes,
    );
    let components = p.components();
    let mut active_index_names: Vec<String> =
        p.active_indexes.iter().map(|i| i.name.clone()).collect();
    active_index_names.sort();
    let stored_column_names: Vec<String> = p
        .expected_stored_columns
        .iter()
        .filter_map(|(id, _)| {
            fuse_table
                .schema()
                .fields()
                .iter()
                .find(|f| f.column_id() == *id)
                .map(|f| f.name().to_string())
        })
        .collect();
    let claims_enabled =
        !fuse_table.is_temp() && ctx.get_settings().get_enable_table_lock().unwrap_or(false);
    let coordination = if claims_enabled {
        format!(
            "segment_claims (max_segments_per_round: {})",
            MAX_SEGMENT_LOCATIONS_PER_CLAIM
        )
    } else {
        "none".to_string()
    };
    let explain = RefreshExplainInfo {
        segment_count: p.seg_stats.len(),
        exhausted_snapshot: p.exhausted_snapshot,
        stored_blocks: components.stored_blocks,
        index_blocks: components.index_blocks,
        virtual_blocks: components.virtual_blocks,
        active_index_names,
        stored_column_names,
        pre_resolved_mutations: p.pre_resolved_mutations.len(),
        execution_nodes: if dist { cluster_nodes } else { 1 },
        distributed: dist,
        coordination,
    };
    let mut root = PhysicalPlan::new(RefreshSource {
        meta: PhysicalPlanMeta::new("RefreshSource"),
        parts: p.parts,
        table_info: table_info.clone(),
        spec: RefreshSpec {
            index_names: p.spec_index_names,
            segment_layouts: p.segment_layouts,
            presampled_blocks: p.presampled_blocks,
            table_meta_timestamps: ts,
            explain,
        },
    });
    if dist {
        root = PhysicalPlan::new(Exchange {
            input: root,
            kind: FragmentKind::Merge,
            keys: vec![],
            allow_adjust_parallelism: true,
            ignore_exchange: false,
            meta: PhysicalPlanMeta::new("Exchange"),
        });
    }
    let mut plan = PhysicalPlan::new(CommitSink {
        input: root,
        table_info,
        snapshot: Some(p.snapshot),
        commit_type: CommitType::Refresh {
            expected_indexes: p.active_indexes,
            expected_stored_columns: p.expected_stored_columns,
            pre_resolved_mutations: p.pre_resolved_mutations,
            commit_receipt,
        },
        update_stream_meta: vec![],
        recluster_info: None,
        table_meta_timestamps: ts,
        meta: PhysicalPlanMeta::new("CommitSink"),
        expected_ttl: None,
    });
    plan.adjust_plan_id(&mut 0);
    Ok(plan)
}

impl std::fmt::Debug for RefreshSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RefreshSource")
            .field("parts", &self.parts.len())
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

    fn formatter(&self) -> Result<Box<dyn PhysicalFormat + '_>> {
        let info = &self.spec.explain;
        let mut nodes = vec![
            FormatTreeNode::new(format!("table: {}", self.table_info.desc.replace('\'', ""))),
            FormatTreeNode::new(if info.distributed {
                format!("execution: distributed (nodes: {})", info.execution_nodes)
            } else {
                format!("execution: local (nodes: {})", info.execution_nodes.max(1))
            }),
            FormatTreeNode::new(format!(
                "round_blocks: {} (segments: {}, exhausted: {})",
                self.parts.len(),
                info.segment_count,
                info.exhausted_snapshot
            )),
        ];
        let mut comp_parts = Vec::new();
        if info.stored_blocks > 0 {
            comp_parts.push(format!("stored: {}", info.stored_blocks));
        }
        if info.index_blocks > 0 {
            comp_parts.push(format!("index: {}", info.index_blocks));
        }
        if info.virtual_blocks > 0 {
            comp_parts.push(format!("virtual: {}", info.virtual_blocks));
        }
        if !comp_parts.is_empty() {
            nodes.push(FormatTreeNode::new(format!(
                "components: [{}]",
                comp_parts.join(", ")
            )));
        }
        if !info.stored_column_names.is_empty() {
            nodes.push(FormatTreeNode::new(format!(
                "stored_columns: [{}]",
                info.stored_column_names.join(", ")
            )));
        }
        if !info.active_index_names.is_empty() {
            nodes.push(FormatTreeNode::new(format!(
                "indexes: [{}]",
                info.active_index_names.join(", ")
            )));
        }
        if !self.spec.segment_layouts.is_empty() {
            nodes.push(FormatTreeNode::new(format!(
                "virtual_segments: {}",
                self.spec.segment_layouts.len()
            )));
        }
        if info.pre_resolved_mutations > 0 {
            nodes.push(FormatTreeNode::new(format!(
                "pre_resolved_mutations: {}",
                info.pre_resolved_mutations
            )));
        }
        if !info.coordination.is_empty() {
            nodes.push(FormatTreeNode::new(format!(
                "coordination: {}",
                info.coordination
            )));
        }
        Ok(Box::new(RefreshSourceFormatter {
            meta: &self.meta,
            nodes,
        }))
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
        retain_local_presampled_blocks(&self.spec.presampled_blocks, &self.parts);
        builder.ctx.set_partitions(self.parts.clone())?;
        let params = UnifiedRefreshPipelineParams {
            index_names: self.spec.index_names.clone(),
            segment_layouts: self.spec.segment_layouts.clone(),
            presampled_blocks: self.spec.presampled_blocks.clone(),
            table_meta_timestamps: self.spec.table_meta_timestamps,
            total_blocks: self.parts.len(),
            local_parts: None,
        };
        fuse_table.build_unified_refresh_pipeline(
            builder.ctx.clone(),
            params,
            &mut builder.main_pipeline,
        )?;
        builder.main_pipeline.try_resize(1)
    }
}

struct RefreshSourceFormatter<'a> {
    meta: &'a PhysicalPlanMeta,
    nodes: Vec<FormatTreeNode<String>>,
}

impl PhysicalFormat for RefreshSourceFormatter<'_> {
    fn get_meta(&self) -> &PhysicalPlanMeta {
        self.meta
    }

    fn format(&self, _ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        Ok(FormatTreeNode::with_children(
            self.meta.name.clone(),
            self.nodes.clone(),
        ))
    }

    fn format_join(&self, _ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        Ok(FormatTreeNode::new(self.meta.name.clone()))
    }

    fn partial_format(&self, _ctx: &mut FormatContext<'_>) -> Result<FormatTreeNode<String>> {
        Ok(FormatTreeNode::new(self.meta.name.clone()))
    }
}

fn retain_local_presampled_blocks(
    presampled: &Mutex<HashMap<String, DataBlock>>,
    local_parts: &Partitions,
) {
    let mut map = presampled.lock();
    if !map.is_empty() {
        let locs: HashSet<&str> = local_parts
            .partitions
            .iter()
            .filter_map(|p| {
                UnifiedRefreshPartInfo::from_part(p)
                    .ok()
                    .map(|i| i.block_meta.location.0.as_str())
            })
            .collect();
        map.retain(|loc, _| locs.contains(loc.as_str()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_unified_refresh_source_flight_serde_and_distribution() {
        let bm: BlockMeta = serde_json::from_str(
            r#"{"row_count":10,"block_size":1024,"file_size":512,"col_stats":{},"col_metas":{},"location":["1/b0.parquet",0],"bloom_filter_index_size":0,"compression":"Lz4"}"#,
        )
        .unwrap();
        let p0 = UnifiedRefreshPartInfo::legacy_vc(
            BlockMetaIndex {
                segment_idx: 0,
                block_idx: 0,
            },
            Arc::new(bm),
        )
        .create();
        let parts = Partitions::create(PartitionsShuffleKind::Mod, vec![p0]);
        let pre = Arc::new(Mutex::new(HashMap::from([
            ("1/b0.parquet".into(), DataBlock::empty()),
            ("1/b1.parquet".into(), DataBlock::empty()),
        ])));
        retain_local_presampled_blocks(&pre, &parts);
        assert!(pre.lock().len() == 1 && pre.lock().contains_key("1/b0.parquet"));

        let vp = VirtualColumnPath {
            source_column_id: 2,
            path: "price".into(),
        };
        let spec = RefreshSpec {
            index_names: vec!["inv0".into()],
            segment_layouts: HashMap::from([(
                0,
                Arc::new(VirtualColumnLayout {
                    direct_paths: vec![vp],
                }),
            )]),
            presampled_blocks: pre,
            table_meta_timestamps: TableMetaTimestamps::new(None, chrono::Duration::hours(1)),
            explain: RefreshExplainInfo::default(),
        };
        let plan = PhysicalPlan::new(RefreshSource {
            meta: PhysicalPlanMeta::new("RefreshSource"),
            parts,
            table_info: TableInfo::default(),
            spec,
        });
        let raw = serde_json::to_vec(&plan).unwrap();
        let p2: PhysicalPlan = serde_json::from_slice(&raw).unwrap();
        let dec = RefreshSource::from_physical_plan(&p2).unwrap();
        assert_eq!(dec.parts.len(), 1);
        assert_eq!(dec.spec.segment_layouts[&0].direct_paths[0].path, "price");
        assert!(dec.spec.presampled_blocks.lock().is_empty());

        let mk = |index_type| TableIndex {
            name: "i".into(),
            column_ids: vec![1],
            sync_creation: false,
            options: Default::default(),
            index_type,
            version: "v1".into(),
        };
        let (inv, ng) = (mk(TableIndexType::Inverted), mk(TableIndexType::Ngram));
        assert!(should_distribute_refresh(true, 4, &[inv.clone()]));
        assert!(!should_distribute_refresh(true, 4, &[ng]));
        assert!(!should_distribute_refresh(true, 1, &[inv]));
    }
}
