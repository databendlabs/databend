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

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::FunctionContext;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::UpdateStreamMetaReq;
use databend_common_sql::ColumnSet;
use databend_common_sql::MetadataRef;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::optimizer::ir::PlannedQuery;
use databend_common_sql::optimizer::ir::RelExpr;
use databend_common_sql::optimizer::ir::StatContext;
use databend_common_sql::plans::PhysicalRelOperator;
use databend_common_storages_fuse::FuseLazyPartInfo;
use databend_common_storages_stream::stream_table::STREAM_ENGINE;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::table::FUSE_ENGINE;

use crate::physical_plans::MutationSource;
use crate::physical_plans::PhysicalPlanCast;
use crate::physical_plans::explain::PlanStatsInfo;
use crate::physical_plans::finalize_broadcast_right_joins;
use crate::physical_plans::optimize_distributed_fuse_pruning;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::recount_materialized_cte_refs;
use crate::physical_plans::rename_duplicate_materialized_ctes;
use crate::sessions::TableContext;

pub struct PhysicalPlanBuilder {
    pub metadata: MetadataRef,
    pub ctx: Arc<dyn TableContext>,
    pub func_ctx: FunctionContext,
    pub dry_run: bool,
    // DataMutation info, used to build MergeInto physical plan
    pub mutation_build_info: Option<MutationBuildInfo>,
    pub cte_required_columns: HashMap<String, ColumnSet>,
    pub cte_schemas: HashMap<String, DataSchemaRef>,
    pub is_cte_required_columns_collected: bool,
    pub build_depth: usize,
    pub in_recursive_cte: bool,
    /// Scan IDs that can use the post-pruning block metadata exchange if their finalized
    /// physical-plan fragment runs on all executors.
    pub distributed_fuse_pruning_scans: HashSet<usize>,
}

impl PhysicalPlanBuilder {
    pub fn new(metadata: MetadataRef, ctx: Arc<dyn TableContext>, dry_run: bool) -> Self {
        let func_ctx = ctx.get_function_context().unwrap();
        Self {
            metadata,
            ctx,
            func_ctx,
            dry_run,
            mutation_build_info: None,
            cte_required_columns: HashMap::new(),
            cte_schemas: HashMap::new(),
            is_cte_required_columns_collected: false,
            build_depth: 0,
            in_recursive_cte: false,
            distributed_fuse_pruning_scans: HashSet::new(),
        }
    }

    pub fn build_plan_stat_info(&self, s_expr: &PExpr) -> Result<PlanStatsInfo> {
        let rel_expr = RelExpr::with_p_expr(s_expr);
        let stat_context = StatContext::new(self.func_ctx.clone(), &self.ctx.get_settings());
        let stat_info = rel_expr.derive_cardinality(&stat_context)?;

        Ok(PlanStatsInfo {
            estimated_rows: stat_info.cardinality,
        })
    }

    /// Build a planned query; recursive operator builders consume its physical expression.
    pub async fn build_query(
        &mut self,
        query: &PlannedQuery,
        required: ColumnSet,
    ) -> Result<PhysicalPlan> {
        self.build(query.expr(), required).await
    }

    pub async fn build(&mut self, s_expr: &PExpr, required: ColumnSet) -> Result<PhysicalPlan> {
        let is_root_build = self.build_depth == 0;
        if is_root_build {
            self.ctx.clear_pruned_partitions_stats();
            self.distributed_fuse_pruning_scans.clear();
        }

        if !self.is_cte_required_columns_collected {
            if Self::requires_cte_column_collection(s_expr) {
                self.collect_cte_required_columns(s_expr, required.clone())?;
            }
            self.is_cte_required_columns_collected = true;
        }

        self.build_depth += 1;
        let build_result = self.build_physical_plan(s_expr, required).await;
        self.build_depth -= 1;

        let mut plan = build_result?;
        if is_root_build {
            let folded_tables: Vec<_> = self
                .metadata
                .read()
                .folded_source_table_indexes()
                .iter()
                .copied()
                .collect();
            self.register_folded_source_tables(&folded_tables)?;
            if !self.cte_required_columns.is_empty() {
                rename_duplicate_materialized_ctes(&mut plan);
                recount_materialized_cte_refs(&mut plan);
            }
            plan = finalize_broadcast_right_joins(&plan, || {
                self.ctx.broadcast_registry().next_broadcast_id()
            })?;
            plan = optimize_distributed_fuse_pruning(&plan, &self.distributed_fuse_pruning_scans);
            plan.adjust_plan_id(&mut 0);
            self.publish_synchronous_pruning_stats(&plan);
        }

        Ok(plan)
    }

    #[recursive::recursive]
    fn publish_synchronous_pruning_stats(&self, plan: &PhysicalPlan) {
        // Only leaves own pruning results. In particular, a FuseBlockRead and
        // its FusePrune refer to the same scan on either side of an exchange.
        let mut children = plan.children().peekable();
        if children.peek().is_some() {
            for child in children {
                self.publish_synchronous_pruning_stats(child);
            }
            return;
        }
        let (parts, stats) = if let Some(source) = MutationSource::from_physical_plan(plan) {
            (&source.partitions, &source.statistics)
        } else if let Some(source) = plan.try_find_single_data_source() {
            let is_fuse = matches!(&source.source_info, DataSourceInfo::TableSource(t)
                if matches!(t.engine(), FUSE_ENGINE | STREAM_ENGINE));
            if !is_fuse && source.statistics.pruning_stats == Default::default() {
                return;
            }
            (&source.parts, &source.statistics)
        } else {
            return;
        };
        // The snapshot block count belongs to the coordinator. Workers publish
        // only what survived pruning on their own subset of segments.
        let stats = if parts
            .partitions
            .first()
            .is_some_and(|p| p.as_any().is::<FuseLazyPartInfo>())
        {
            PartStatistics {
                partitions_total: stats.partitions_total,
                ..PartStatistics::default_exact()
            }
        } else {
            stats.clone()
        };
        self.ctx.set_pruned_partitions_stats(plan.get_id(), stats);
    }

    #[async_recursion::async_recursion(#[recursive::recursive])]
    pub async fn build_physical_plan(
        &mut self,
        s_expr: &PExpr,
        required: ColumnSet,
    ) -> Result<PhysicalPlan> {
        // Build stat info.
        let stat_info = self.build_plan_stat_info(s_expr)?;
        match s_expr.plan() {
            PhysicalRelOperator::Scan(scan) => {
                self.build_table_scan(scan, required, stat_info).await
            }
            PhysicalRelOperator::DummyTableScan(dummy_scan) => {
                self.build_dummy_table_scan(dummy_scan).await
            }
            PhysicalRelOperator::Join(join) => {
                self.build_join(s_expr, join, required, stat_info).await
            }
            PhysicalRelOperator::EvalScalar(eval_scalar) => {
                self.build_eval_scalar(s_expr, eval_scalar, required, stat_info)
                    .await
            }
            PhysicalRelOperator::Filter(filter) => {
                self.build_filter(s_expr, filter, required, stat_info).await
            }
            PhysicalRelOperator::Aggregate(agg) => {
                self.build_aggregate(s_expr, agg, required, stat_info).await
            }
            PhysicalRelOperator::Window(window) => {
                self.build_window(s_expr, window, required, stat_info).await
            }
            PhysicalRelOperator::WindowGroup(window_group) => {
                self.build_window_group(s_expr, window_group, required, stat_info)
                    .await
            }
            PhysicalRelOperator::Sort(sort) => {
                self.build_sort(s_expr, sort, required, stat_info).await
            }
            PhysicalRelOperator::TopN(top_n) => {
                self.build_top_n(s_expr, top_n, required, stat_info).await
            }
            PhysicalRelOperator::Limit(limit) => {
                self.build_limit(s_expr, limit, required, stat_info).await
            }
            PhysicalRelOperator::Exchange(exchange) => {
                self.build_exchange(s_expr, exchange, required).await
            }
            PhysicalRelOperator::UnionAll(union_all) => {
                self.build_union_all(s_expr, union_all, required, stat_info)
                    .await
            }
            PhysicalRelOperator::ProjectSet(project_set) => {
                self.build_project_set(s_expr, project_set, required, stat_info)
                    .await
            }
            PhysicalRelOperator::ConstantTableScan(scan) => {
                self.build_constant_table_scan(scan, required).await
            }
            PhysicalRelOperator::ExpressionScan(scan) => {
                self.build_expression_scan(s_expr, scan, required).await
            }
            PhysicalRelOperator::CacheScan(scan) => self.build_cache_scan(scan, required).await,
            PhysicalRelOperator::Udf(udf) => self.build_udf(s_expr, udf, required, stat_info).await,
            PhysicalRelOperator::RecursiveCteScan(scan) => {
                self.build_recursive_cte_scan(scan, stat_info).await
            }
            PhysicalRelOperator::AsyncFunction(async_func) => {
                self.build_async_func(s_expr, async_func, required, stat_info)
                    .await
            }
            PhysicalRelOperator::Mutation(mutation) => {
                self.build_mutation(s_expr, mutation, required).await
            }
            PhysicalRelOperator::MutationSource(mutation_source) => {
                self.build_mutation_source(mutation_source, required).await
            }
            PhysicalRelOperator::CompactBlock(compact) => self.build_compact_block(compact).await,
            PhysicalRelOperator::MaterializedCTE(materialized_cte) => {
                self.build_materialized_cte(s_expr, materialized_cte, stat_info)
                    .await
            }
            PhysicalRelOperator::MaterializedCTERef(cte_consumer) => {
                self.build_cte_consumer(cte_consumer, stat_info).await
            }
            PhysicalRelOperator::Sequence(sequence) => {
                self.build_sequence(s_expr, sequence, stat_info, required)
                    .await
            }
        }
    }

    pub fn set_mutation_build_info(&mut self, mutation_build_info: MutationBuildInfo) {
        self.mutation_build_info = Some(mutation_build_info);
    }

    pub fn set_metadata(&mut self, metadata: MetadataRef) {
        self.metadata = metadata;
    }

    pub(crate) fn derive_children_required_columns(
        &self,
        s_expr: &PExpr,
        parent_required: &ColumnSet,
    ) -> Result<Vec<ColumnSet>> {
        Ok(s_expr
            .plan()
            .derive_children_required_columns(s_expr.arity(), parent_required))
    }

    #[recursive::recursive]
    fn requires_cte_column_collection(s_expr: &PExpr) -> bool {
        matches!(
            s_expr.plan(),
            PhysicalRelOperator::Sequence(_) | PhysicalRelOperator::MaterializedCTERef(_)
        ) || s_expr.children().any(Self::requires_cte_column_collection)
    }

    fn collect_cte_required_columns(&mut self, s_expr: &PExpr, required: ColumnSet) -> Result<()> {
        match s_expr.plan() {
            PhysicalRelOperator::MaterializedCTERef(cte_ref) => {
                let mut required_mapped = ColumnSet::new();
                for col in required {
                    if let Some(mapped) = cte_ref.column_mapping.get(&col) {
                        required_mapped.insert(*mapped);
                    }
                }
                self.cte_required_columns
                    .entry(cte_ref.cte_name.clone())
                    .and_modify(|cols| {
                        *cols = cols.union(&required_mapped).cloned().collect();
                    })
                    .or_insert(required_mapped);
                Ok(())
            }
            PhysicalRelOperator::Sequence(_) => {
                // The right child contains all consumers for the left CTE definition.
                self.collect_cte_required_columns(s_expr.child(1)?, required)?;

                let left_child = s_expr.child(0)?;
                let PhysicalRelOperator::MaterializedCTE(cte) = left_child.plan() else {
                    return Err(ErrorCode::Internal(
                        "Sequence left child is expected to be MaterializedCTE".to_string(),
                    ));
                };
                let cte_required = self
                    .cte_required_columns
                    .get(&cte.cte_name)
                    .ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "CTE required columns not found for CTE name: {}",
                            cte.cte_name
                        ))
                    })?
                    .clone();
                self.collect_cte_required_columns(left_child.child(0)?, cte_required)?;
                Ok(())
            }
            _ => {
                let child_required = self.derive_children_required_columns(s_expr, &required)?;
                for (idx, columns) in child_required.into_iter().enumerate() {
                    self.collect_cte_required_columns(s_expr.child(idx)?, columns)?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Clone)]
pub struct MutationBuildInfo {
    pub table_info: TableInfo,
    pub table_snapshot: Option<Arc<TableSnapshot>>,
    pub update_stream_meta: Vec<UpdateStreamMetaReq>,
    pub partitions: Partitions,
    pub statistics: PartStatistics,
    pub table_meta_timestamps: TableMetaTimestamps,
    /// Set when a Direct UPDATE writes only the columns it changes, and so reads only the
    /// columns it reads or writes. A dual-write partial UPDATE also writes whole blocks and
    /// reads every column.
    pub partial_update: bool,
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_sql::optimizer::ir::PExpr;
    use databend_common_sql::plans::DummyTableScan;
    use databend_common_sql::plans::Limit;
    use databend_common_sql::plans::MaterializedCTERef;
    use databend_common_sql::plans::Sequence;

    use super::PhysicalPlanBuilder;

    #[test]
    fn test_requires_cte_column_collection() {
        let leaf = PExpr::create_leaf(DummyTableScan::new());
        let limit = Limit {
            before_exchange: false,
            limit: Some(1),
            offset: 0,
            lazy_columns: Default::default(),
        };
        let ordinary_plan = PExpr::create_unary(limit.clone(), leaf.clone());
        assert!(!PhysicalPlanBuilder::requires_cte_column_collection(
            &ordinary_plan
        ));

        let sequence = PExpr::create_binary(Sequence, leaf.clone(), leaf.clone());
        let nested_sequence = PExpr::create_unary(limit, sequence);
        assert!(PhysicalPlanBuilder::requires_cte_column_collection(
            &nested_sequence
        ));

        let cte_ref = PExpr::create_leaf(MaterializedCTERef {
            cte_name: "cte".to_string(),
            output_columns: vec![],
            def: databend_common_sql::optimizer::ir::SExpr::create_leaf(DummyTableScan::new()),
            column_mapping: HashMap::new(),
            stat_info: None,
        });
        assert!(PhysicalPlanBuilder::requires_cte_column_collection(
            &cte_ref
        ));
    }
}
