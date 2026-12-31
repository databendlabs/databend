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

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::optimizer::cost::Cost;
use crate::optimizer::cost::CostModel;
use crate::optimizer::cost::row_width::build_weight;
use crate::optimizer::cost::row_width::effective_cost_rows;
use crate::optimizer::cost::row_width::estimate_row_width;
use crate::optimizer::cost::row_width::row_width_factor;
use crate::optimizer::cost::row_width::summarize_memo_group;
use crate::optimizer::ir::MExpr;
use crate::optimizer::ir::Memo;
use crate::plans::ConstantTableScan;
use crate::plans::Exchange;
use crate::plans::Join;
use crate::plans::JoinType;
use crate::plans::PhysicalRelOperator;
use crate::plans::Scan;

#[derive(Default)]
pub struct DefaultCostModel {
    compute_per_row: f64,
    hash_table_per_row: f64,
    aggregate_per_row: f64,
    network_per_row: f64,

    /// The number of peers in the cluster to
    /// exchange data with.
    cluster_peers: usize,

    /// Degree of parallelism on each node.
    degree_of_parallelism: usize,
}

impl CostModel for DefaultCostModel {
    fn compute_cost(&self, memo: &Memo, m_expr: &MExpr) -> Result<Cost> {
        self.compute_cost_impl(memo, m_expr)
    }
}

impl DefaultCostModel {
    pub fn new(ctx: Arc<dyn TableContext>) -> Result<Self> {
        let settings = ctx.get_settings();
        let hash_table_per_row = settings.get_cost_factor_hash_table_per_row()? as f64;
        let aggregate_per_row = settings.get_cost_factor_aggregate_per_row()? as f64;
        let network_per_row = settings.get_cost_factor_network_per_row()? as f64;
        Ok(DefaultCostModel {
            compute_per_row: 1.0,
            hash_table_per_row,
            aggregate_per_row,
            network_per_row,
            cluster_peers: 1,
            degree_of_parallelism: 8,
        })
    }

    pub fn with_cluster_peers(mut self, cluster_peers: usize) -> Self {
        self.cluster_peers = cluster_peers;
        self
    }

    pub fn with_degree_of_parallelism(mut self, inter_node_parallelism: usize) -> Self {
        self.degree_of_parallelism = inter_node_parallelism;
        self
    }

    fn compute_cost_impl(&self, memo: &Memo, m_expr: &MExpr) -> Result<Cost> {
        match m_expr
            .plan
            .physical()
            .ok_or_else(|| ErrorCode::Internal("Cannot cost a logical Memo candidate"))?
            .as_ref()
        {
            PhysicalRelOperator::Scan(plan) => self.compute_cost_scan(memo, m_expr, plan),
            PhysicalRelOperator::ConstantTableScan(plan) => self.compute_cost_constant_scan(plan),
            PhysicalRelOperator::DummyTableScan(_) => Ok(Cost(0.0)),
            PhysicalRelOperator::Join(plan) => self.compute_cost_join(memo, m_expr, plan),
            PhysicalRelOperator::UnionAll(_) => self.compute_cost_union_all(memo, m_expr),
            PhysicalRelOperator::Aggregate(_) => self.compute_aggregate(memo, m_expr),

            PhysicalRelOperator::EvalScalar(_)
            | PhysicalRelOperator::Filter(_)
            | PhysicalRelOperator::Window(_)
            | PhysicalRelOperator::WindowGroup(_)
            | PhysicalRelOperator::Sort(_)
            | PhysicalRelOperator::ProjectSet(_)
            | PhysicalRelOperator::Udf(_)
            | PhysicalRelOperator::Limit(_)
            | PhysicalRelOperator::TopN(_) => self.compute_cost_unary_common_operator(memo, m_expr),

            PhysicalRelOperator::Exchange(_) => self.compute_cost_exchange(memo, m_expr),

            _ => Err(ErrorCode::Internal("Cannot compute cost from logical plan")),
        }
    }

    fn compute_cost_scan(&self, memo: &Memo, m_expr: &MExpr, _plan: &Scan) -> Result<Cost> {
        // Since we don't have alternations(e.g. index scan) for table scan for now, we just ignore
        // the I/O cost and treat `PhysicalScan` as normal computation.
        let group = memo.group(m_expr.group_index)?;
        let cost = group.stat_info.cardinality * self.compute_per_row;
        Ok(Cost(cost))
    }

    fn compute_cost_constant_scan(&self, plan: &ConstantTableScan) -> Result<Cost> {
        let cost = plan.num_rows as f64 * self.compute_per_row;
        Ok(Cost(cost))
    }

    fn compute_cost_join(&self, memo: &Memo, m_expr: &MExpr, plan: &Join) -> Result<Cost> {
        let build_group_id = m_expr.children[1];
        let build_group = memo.group(build_group_id)?;
        let probe_group = m_expr.child_group(memo, 0)?;
        let probe_card = probe_group.stat_info.cardinality;

        let build_cols = memo
            .group(m_expr.group_index)?
            .required_columns
            .as_subset()
            .map(|parent_req| {
                let mut required = plan.build_required_columns(parent_req);
                required.retain(|col| build_group.relational_prop.output_columns.contains(col));
                required
            });
        let cs = build_cols
            .as_ref()
            .unwrap_or(&build_group.relational_prop.output_columns);
        let build_sum = summarize_memo_group(memo, build_group_id);
        let build_weighted_rows = build_weight(&build_group.stat_info, cs, &build_sum);

        let mut cost =
            build_weighted_rows * self.hash_table_per_row + probe_card * self.compute_per_row;

        if matches!(plan.join_type, JoinType::RightAnti | JoinType::RightSemi) {
            // Due to implementation reasons, right semi join is more expensive than left semi join
            // So if join type is right anti or right semi, cost needs multiply three (an approximate value)
            cost *= 3.0;
        }
        Ok(Cost(cost))
    }

    /// Compute cost for the unary operators that perform simple computation(e.g. `Project`, `Filter`, `EvalScalar`).
    ///
    /// TODO(leiysky): Since we don't have alternation for `Aggregate` for now, we just
    /// treat `Aggregate` as normal computation.
    fn compute_cost_unary_common_operator(&self, memo: &Memo, m_expr: &MExpr) -> Result<Cost> {
        let group = m_expr.child_group(memo, 0)?;
        let card = group.stat_info.cardinality;
        let cost = card * self.compute_per_row;
        Ok(Cost(cost))
    }

    fn compute_cost_union_all(&self, memo: &Memo, m_expr: &MExpr) -> Result<Cost> {
        let left_group = m_expr.child_group(memo, 0)?;
        let right_group = m_expr.child_group(memo, 1)?;
        let card = left_group.stat_info.cardinality + right_group.stat_info.cardinality;
        let cost = card * self.compute_per_row;
        Ok(Cost(cost))
    }

    fn compute_aggregate(&self, memo: &Memo, m_expr: &MExpr) -> Result<Cost> {
        let group = m_expr.child_group(memo, 0)?;
        let card = group.stat_info.cardinality;
        let cost = card * self.aggregate_per_row;
        Ok(Cost(cost))
    }

    fn compute_cost_exchange(&self, memo: &Memo, m_expr: &MExpr) -> Result<Cost> {
        let exchange: Exchange = m_expr
            .plan
            .physical()
            .unwrap()
            .as_ref()
            .clone()
            .try_into()?;
        let group = memo.group(m_expr.group_index)?;
        let req_cols = group.required_columns.as_subset().map(|req| {
            let mut cols = req.clone();
            cols.retain(|c| group.relational_prop.output_columns.contains(c));
            cols
        });
        let cs = req_cols
            .as_ref()
            .unwrap_or(&group.relational_prop.output_columns);
        let sum = summarize_memo_group(memo, m_expr.group_index);
        let width_factor =
            row_width_factor(estimate_row_width(cs, Some(&group.stat_info), &sum).row_bytes);
        let eff_rows = effective_cost_rows(&group.stat_info, &sum);
        let net_rows = eff_rows * width_factor;

        let cost = match exchange {
            Exchange::NodeToNodeHash(_) | Exchange::GlobalHash(_) => {
                // On an N-node cluster (`cluster_peers > 1`), `1/N` of hash-partitioned rows
                // stay on their local worker without crossing the network.
                let remote_fraction = if self.cluster_peers > 1 {
                    (self.cluster_peers - 1) as f64 / self.cluster_peers as f64
                } else {
                    1.0
                };
                net_rows * self.network_per_row * remote_fraction
                    + group.stat_info.cardinality * self.compute_per_row
            }
            Exchange::Merge | Exchange::MergeSort => {
                // Merge is essentially a very expensive operation cause it will break the parallelism.
                // Thus we give it a very high cost so we can avoid it as much as possible.
                net_rows * self.network_per_row
                    + group.stat_info.cardinality
                        * self.compute_per_row
                        * self.cluster_peers as f64
                        * self.degree_of_parallelism as f64
                        * 100.0
            }
            Exchange::Broadcast => {
                let extra_peers = self.cluster_peers.saturating_sub(1) as f64;
                // Replicating a build input across `cluster_peers` forces every peer to
                // materialize and build the full hash table instead of a `1/N` shard; once
                // replicated build cardinality exceeds L3 cache working set (~4M rows),
                // per-node DRAM hash-build and probe cache misses scale super-linearly.
                let l3_spill_factor = (eff_rows / 4_000_000.0).clamp(1.0, 12.0);
                let replicated_build_cost = if extra_peers > 0.0 && eff_rows > 2_000_000.0 {
                    build_weight(&group.stat_info, cs, &sum)
                        * self.hash_table_per_row
                        * l3_spill_factor
                        * extra_peers
                } else {
                    0.0
                };
                net_rows * self.network_per_row * extra_peers + replicated_build_cost
            }
        };
        Ok(Cost(cost))
    }
}
