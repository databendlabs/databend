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

use databend_common_catalog::table_context::TableContextCluster;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::types::*;
use databend_common_expression::*;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::optimizer::ir::Distribution;
use databend_common_sql::plans::JoinType;

use crate::clusters::ClusterHelper;
use crate::physical_plans::Exchange;
use crate::physical_plans::HashJoin;
use crate::physical_plans::MaterializedCTE;
use crate::physical_plans::Sequence;
use crate::physical_plans::physical_plan::*;

pub const BROADCAST_ROW_ID_COL_NAME: &str = "__broadcast_row_id";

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
        let prefix = (b.ctx.get_cluster().ordered_rank_and_count().0 as u64) << 48;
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

/// Finalizes broadcast `RIGHT / RIGHT ANTI / RIGHT SEMI` joins across the completed `PhysicalPlan`.
///
/// Fragments that execute on a single node (`Root`, non-root fragments with an `Exchange(Merge)`
/// input, or non-distributed plans) downgrade `Exchange(Expansive)` to `Exchange(Merge)` without
/// allocating a cross-node `broadcast_right_sync_id`. Distributed fragments that run on all
/// executors wrap the build input in [`AttachBroadcastRowId`] and allocate a sync channel ID.
pub fn finalize_broadcast_right_joins(
    plan: &PhysicalPlan,
    mut next_sync_id: impl FnMut() -> u32,
) -> Result<PhysicalPlan> {
    let plan_is_distributed = plan.is_distributed_plan();
    finalize_broadcast_right_fragment(plan, false, plan_is_distributed, &mut next_sync_id)
}

#[recursive::recursive]
fn fragment_has_merge_input(plan: &PhysicalPlan) -> bool {
    if let Some(exchange) = Exchange::from_physical_plan(plan) {
        return exchange.kind == FragmentKind::Merge;
    }
    if MaterializedCTE::check_physical_plan(plan) {
        return false;
    }
    if let Some(seq) = Sequence::from_physical_plan(plan) {
        return fragment_has_merge_input(&seq.right);
    }
    plan.children().any(fragment_has_merge_input)
}

#[recursive::recursive]
fn finalize_broadcast_right_fragment(
    plan: &PhysicalPlan,
    runs_on_all_executors: bool,
    plan_is_distributed: bool,
    next_sync_id: &mut dyn FnMut() -> u32,
) -> Result<PhysicalPlan> {
    if let Some(exchange) = Exchange::from_physical_plan(plan) {
        let child_all_executors = plan_is_distributed && !fragment_has_merge_input(&exchange.input);
        let input = finalize_broadcast_right_fragment(
            &exchange.input,
            child_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        return Ok(exchange.derive(vec![input]));
    }
    if let Some(cte) = MaterializedCTE::from_physical_plan(plan) {
        let child_all_executors = plan_is_distributed && !fragment_has_merge_input(&cte.input);
        let input = finalize_broadcast_right_fragment(
            &cte.input,
            child_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        return Ok(cte.derive(vec![input]));
    }
    if let Some(seq) = Sequence::from_physical_plan(plan) {
        let left = finalize_broadcast_right_fragment(
            &seq.left,
            runs_on_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        let right = finalize_broadcast_right_fragment(
            &seq.right,
            runs_on_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        return Ok(seq.derive(vec![left, right]));
    }
    if let Some(join) = HashJoin::from_physical_plan(plan) {
        let probe = finalize_broadcast_right_fragment(
            &join.probe,
            runs_on_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        let mut build = finalize_broadcast_right_fragment(
            &join.build,
            runs_on_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?;
        let mut sync_update = None;
        if join.broadcast_right_sync_id.is_none()
            && matches!(
                join.join_type,
                JoinType::Right | JoinType::RightAnti | JoinType::RightSemi
            )
            && Exchange::from_physical_plan(&build)
                .is_some_and(|ex| ex.kind == FragmentKind::Expansive)
        {
            let probe_dist = if runs_on_all_executors {
                Distribution::Random
            } else {
                Distribution::Serial
            };
            sync_update = Some(configure_broadcast_right_build(
                join.join_type,
                &probe_dist,
                Some(&databend_common_sql::plans::Exchange::Broadcast),
                &mut build,
                next_sync_id,
            )?);
        }
        let mut updated = join.clone_with_children(probe, build);
        if let Some((sync_id, row_id_off)) = sync_update {
            updated.broadcast_right_sync_id = sync_id;
            updated.broadcast_row_id_offset = row_id_off;
        }
        return Ok(PhysicalPlan::new(updated));
    }

    let mut children = Vec::new();
    for child in plan.children() {
        children.push(finalize_broadcast_right_fragment(
            child,
            runs_on_all_executors,
            plan_is_distributed,
            next_sync_id,
        )?);
    }
    Ok(plan.derive(children))
}

fn configure_broadcast_right_build(
    join_type: JoinType,
    probe_distribution: &Distribution,
    build_side_data_distribution: Option<&databend_common_sql::plans::Exchange>,
    build_side: &mut PhysicalPlan,
    next_sync_id: impl FnOnce() -> u32,
) -> Result<(Option<u32>, Option<usize>)> {
    if !matches!(
        join_type,
        JoinType::Right | JoinType::RightAnti | JoinType::RightSemi
    ) || !matches!(
        build_side_data_distribution,
        Some(databend_common_sql::plans::Exchange::Broadcast)
    ) {
        return Ok((None, None));
    }

    let Some(build_exchange) = Exchange::from_mut_physical_plan(build_side) else {
        return Err(ErrorCode::Internal(
            "broadcast right join build side must be an Exchange node",
        ));
    };
    if *probe_distribution == Distribution::Serial {
        build_exchange.kind = FragmentKind::Merge;
        return Ok((None, None));
    }

    let orig_num_fields = build_exchange.output_schema()?.num_fields();
    let inner = build_exchange.input.clone();
    build_exchange.input = PhysicalPlan::new(AttachBroadcastRowId {
        meta: PhysicalPlanMeta::new("AttachBroadcastRowId"),
        input: inner,
    });
    Ok((Some(next_sync_id()), Some(orig_num_fields)))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::physical_plans::ConstantTableScan;

    fn int64_type() -> DataType {
        DataType::Number(NumberDataType::Int64)
    }

    fn mk_scan(name: &str) -> PhysicalPlan {
        PhysicalPlan::new(ConstantTableScan {
            meta: PhysicalPlanMeta::new("ConstantTableScan"),
            values: vec![],
            num_rows: 0,
            output_schema: DataSchemaRefExt::create(vec![DataField::new(name, int64_type())]),
        })
    }

    fn mk_join(join_type: JoinType, probe: PhysicalPlan, build: PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::new(HashJoin {
            meta: PhysicalPlanMeta::new("HashJoin"),
            projections: BTreeSet::from([0]),
            probe_projections: BTreeSet::from([0]),
            build_projections: BTreeSet::from([0]),
            build,
            probe,
            build_keys: vec![],
            probe_keys: vec![],
            is_null_equal: vec![],
            non_equi_conditions: vec![],
            join_type,
            marker_index: None,
            from_correlated_subquery: false,
            mark_nulls_from_key: false,
            probe_to_build: vec![],
            output_schema: DataSchemaRefExt::create(vec![DataField::new("k", int64_type())]),
            stat_info: None,
            single_to_inner: None,
            build_side_cache_info: None,
            runtime_filter: Default::default(),
            broadcast_id: None,
            broadcast_right_sync_id: None,
            broadcast_row_id_offset: None,
        })
    }

    fn mk_exchange(kind: FragmentKind, input: PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::new(Exchange {
            input,
            kind,
            keys: vec![],
            allow_adjust_parallelism: true,
            ignore_exchange: false,
            meta: PhysicalPlanMeta::new("Exchange"),
        })
    }

    #[test]
    fn broadcast_right_join_single_node_and_distributed_finalization() -> Result<()> {
        for jt in [JoinType::Right, JoinType::RightAnti, JoinType::RightSemi] {
            let mut serial_build = mk_exchange(FragmentKind::Expansive, mk_scan("k"));
            let (sync_id, row_id_off) = configure_broadcast_right_build(
                jt,
                &Distribution::Serial,
                Some(&databend_common_sql::plans::Exchange::Broadcast),
                &mut serial_build,
                || 99,
            )?;
            assert_eq!((sync_id, row_id_off), (None, None));
            let ex = Exchange::from_physical_plan(&serial_build).unwrap();
            assert_eq!(ex.kind, FragmentKind::Merge);
            assert!(!AttachBroadcastRowId::check_physical_plan(&ex.input));

            let mut dist_build = mk_exchange(FragmentKind::Expansive, mk_scan("k"));
            let (sync_id, row_id_off) = configure_broadcast_right_build(
                jt,
                &Distribution::Random,
                Some(&databend_common_sql::plans::Exchange::Broadcast),
                &mut dist_build,
                || 42,
            )?;
            assert_eq!((sync_id, row_id_off), (Some(42), Some(1)));
            let ex = Exchange::from_physical_plan(&dist_build).unwrap();
            assert_eq!(ex.kind, FragmentKind::Expansive);
            assert!(AttachBroadcastRowId::check_physical_plan(&ex.input));
        }

        let mk_right_join = |kind| {
            mk_join(
                JoinType::Right,
                mk_scan("p"),
                mk_exchange(kind, mk_scan("k")),
            )
        };

        // 1) Root fragment downgrades to Merge without allocating a sync ID.
        let mut allocated = 0u32;
        let root_join =
            finalize_broadcast_right_joins(&mk_right_join(FragmentKind::Expansive), || {
                let id = allocated;
                allocated += 1;
                id
            })?;
        assert_eq!(allocated, 0);
        let rj = HashJoin::from_physical_plan(&root_join).unwrap();
        assert_eq!(rj.broadcast_right_sync_id, None);
        assert_eq!(
            Exchange::from_physical_plan(&rj.build).unwrap().kind,
            FragmentKind::Merge
        );

        // 2) Non-root fragment with a sibling `Exchange(Merge)` input downgrades sibling RIGHT* joins.
        let dual_frag = mk_exchange(
            FragmentKind::Merge,
            mk_join(
                JoinType::Inner,
                mk_right_join(FragmentKind::Merge),
                mk_right_join(FragmentKind::Expansive),
            ),
        );
        let finalized_dual = finalize_broadcast_right_joins(&dual_frag, || {
            let id = allocated;
            allocated += 1;
            id
        })?;
        assert_eq!(allocated, 0);
        let outer_ex = Exchange::from_physical_plan(&finalized_dual).unwrap();
        let outer_j = HashJoin::from_physical_plan(&outer_ex.input).unwrap();
        let right_sibling = HashJoin::from_physical_plan(&outer_j.build).unwrap();
        assert_eq!(right_sibling.broadcast_right_sync_id, None);
        assert_eq!(
            Exchange::from_physical_plan(&right_sibling.build)
                .unwrap()
                .kind,
            FragmentKind::Merge
        );

        // 3) True distributed non-root fragment without Merge inputs attaches row ID and allocates sync ID.
        let dist_plan = mk_exchange(FragmentKind::Merge, mk_right_join(FragmentKind::Expansive));
        let finalized_dist = finalize_broadcast_right_joins(&dist_plan, || {
            let id = allocated;
            allocated += 1;
            id
        })?;
        assert_eq!(allocated, 1);
        let dist_ex = Exchange::from_physical_plan(&finalized_dist).unwrap();
        let dist_j = HashJoin::from_physical_plan(&dist_ex.input).unwrap();
        assert_eq!(dist_j.broadcast_right_sync_id, Some(0));
        assert_eq!(dist_j.broadcast_row_id_offset, Some(1));
        assert_eq!(
            Exchange::from_physical_plan(&dist_j.build).unwrap().kind,
            FragmentKind::Expansive
        );
        Ok(())
    }
}
