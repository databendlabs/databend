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

use std::collections::HashSet;

use databend_common_sql::executor::physical_plans::FragmentKind;

use super::BroadcastSink;
use super::EvalScalar;
use super::Exchange;
use super::Filter;
use super::FuseBlockRead;
use super::Limit;
use super::MaterializedCTE;
use super::PhysicalPlan;
use super::PhysicalPlanCast;
use super::TableScan;

/// Inject the Fuse metadata exchange only after the optimizer has finalized the row-data
/// exchanges. A scan inside an existing exchange input can be split into a pruning source and a
/// reader fragment that runs on all executors. A scan in the root fragment may be coordinator-only
/// and must keep the original `TableScan` execution path.
pub fn optimize_distributed_fuse_pruning(
    plan: &PhysicalPlan,
    eligible_scan_ids: &HashSet<usize>,
) -> PhysicalPlan {
    // A plan without exchanges runs only on the local node. Injecting the metadata exchange
    // under a materialized CTE would make it distributed: the CTE producer then runs on all
    // executors while its consumers stay in the local root fragment, so the producers on the
    // other executors read rows that nobody consumes and block on their full channels.
    if eligible_scan_ids.is_empty() || !plan.is_distributed_plan() {
        return plan.clone();
    }

    rewrite(plan, eligible_scan_ids, false, None)
}

#[recursive::recursive]
fn rewrite(
    plan: &PhysicalPlan,
    eligible_scan_ids: &HashSet<usize>,
    can_host_distributed_reader: bool,
    row_limit: Option<usize>,
) -> PhysicalPlan {
    if can_host_distributed_reader
        && let Some(scan) = TableScan::from_physical_plan(plan)
        && eligible_scan_ids.contains(&scan.scan_id)
    {
        return FuseBlockRead::create_with_limit(scan.clone(), row_limit);
    }

    // Propagate a tight `Limit` budget down row-preserving wrappers and Merge exchanges
    // so distributed `FusePrune` fragments also prune progressively instead of scanning
    // every segment eagerly.
    let child_row_limit = if let Some(limit) = plan.as_any().downcast_ref::<Limit>() {
        limit
            .limit
            .map(|l| l.saturating_add(limit.offset))
            .map(|budget| row_limit.map_or(budget, |outer| outer.min(budget)))
    } else if Filter::check_physical_plan(plan) || EvalScalar::check_physical_plan(plan) {
        row_limit
    } else if let Some(exchange) = Exchange::from_physical_plan(plan) {
        matches!(exchange.kind, FragmentKind::Merge)
            .then_some(row_limit)
            .flatten()
    } else {
        None
    };

    // Replacing a scan inside an Exchange input splits that non-root fragment into a pruning
    // source and an intermediate reader fragment. Fragmenter schedules the reader on all
    // executors, so every metadata exchange destination has a receiver. Materialized CTE and
    // broadcast sink inputs are also non-root fragments without requiring a parent Exchange.
    let children_can_host_distributed_reader = can_host_distributed_reader
        || Exchange::check_physical_plan(plan)
        || MaterializedCTE::check_physical_plan(plan)
        || BroadcastSink::check_physical_plan(plan);
    let children = plan
        .children()
        .map(|child| {
            rewrite(
                child,
                eligible_scan_ids,
                children_can_host_distributed_reader,
                child_row_limit,
            )
        })
        .collect();

    plan.derive(children)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_catalog::plan::DataSourceInfo;
    use databend_common_catalog::plan::DataSourcePlan;
    use databend_common_catalog::plan::PartStatistics;
    use databend_common_catalog::plan::Partitions;
    use databend_common_expression::TableSchema;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_sql::executor::physical_plans::FragmentKind;

    use super::*;
    use crate::physical_plans::FusePrune;
    use crate::physical_plans::PhysicalPlanMeta;

    fn table_scan(scan_id: usize) -> PhysicalPlan {
        let schema = Arc::new(TableSchema::empty());
        let mut table_info = TableInfo::simple("default", "t", schema.clone());
        table_info.meta.engine = "FUSE".to_string();
        let source = DataSourcePlan {
            source_info: DataSourceInfo::TableSource(table_info),
            output_schema: schema,
            parts: Partitions::default(),
            statistics: PartStatistics::default(),
            description: String::new(),
            tbl_args: None,
            push_downs: None,
            internal_columns: None,
            base_block_ids: None,
            block_meta_options: Default::default(),
            table_index: 0,
            scan_id,
        };

        TableScan::create(
            scan_id,
            Default::default(),
            Box::new(source),
            None,
            None,
            None,
        )
    }

    #[test]
    fn injects_metadata_exchange_only_into_distributed_fragments() {
        let eligible = HashSet::from([1]);

        let local = optimize_distributed_fuse_pruning(&table_scan(1), &eligible);
        assert!(TableScan::check_physical_plan(&local));

        let distributed = PhysicalPlan::new(Exchange {
            meta: PhysicalPlanMeta::new("Exchange"),
            input: table_scan(1),
            kind: FragmentKind::Merge,
            keys: vec![],
            ignore_exchange: false,
            allow_adjust_parallelism: true,
        });
        let distributed = optimize_distributed_fuse_pruning(&distributed, &eligible);

        let outer_exchange = Exchange::from_physical_plan(&distributed).unwrap();
        let block_read = FuseBlockRead::from_physical_plan(&outer_exchange.input).unwrap();
        let metadata_exchange = Exchange::from_physical_plan(&block_read.input).unwrap();
        assert_eq!(metadata_exchange.kind, FragmentKind::Normal);
        let fuse_prune = FusePrune::from_physical_plan(&metadata_exchange.input).unwrap();
        assert_eq!(fuse_prune.row_limit, None);

        let limited_input = PhysicalPlan::new(Exchange {
            meta: PhysicalPlanMeta::new("Exchange"),
            input: table_scan(1),
            kind: FragmentKind::Merge,
            keys: vec![],
            ignore_exchange: false,
            allow_adjust_parallelism: true,
        });
        let limited = PhysicalPlan::new(Limit {
            meta: PhysicalPlanMeta::new("Limit"),
            input: limited_input,
            limit: Some(50),
            offset: 0,
            stat_info: None,
        });
        let limited = optimize_distributed_fuse_pruning(&limited, &eligible);
        let limit_node = limited.as_any().downcast_ref::<Limit>().unwrap();
        let outer_exchange = Exchange::from_physical_plan(&limit_node.input).unwrap();
        let block_read = FuseBlockRead::from_physical_plan(&outer_exchange.input).unwrap();
        let metadata_exchange = Exchange::from_physical_plan(&block_read.input).unwrap();
        let fuse_prune = FusePrune::from_physical_plan(&metadata_exchange.input).unwrap();
        assert_eq!(fuse_prune.row_limit, Some(50));
    }

    fn materialized_cte(input: PhysicalPlan) -> PhysicalPlan {
        PhysicalPlan::new(MaterializedCTE {
            plan_id: 0,
            stat_info: None,
            input,
            cte_name: "cte".to_string(),
            cte_output_columns: None,
            ref_count: 1,
            channel_size: None,
            meta: PhysicalPlanMeta::new("MaterializedCTE"),
        })
    }

    #[test]
    fn keeps_local_plan_with_materialized_cte_local() {
        let eligible = HashSet::from([1]);

        let local = optimize_distributed_fuse_pruning(&materialized_cte(table_scan(1)), &eligible);
        let cte = MaterializedCTE::from_physical_plan(&local).unwrap();
        assert!(TableScan::check_physical_plan(&cte.input));
        assert!(!local.is_distributed_plan());

        let distributed = PhysicalPlan::new(Exchange {
            meta: PhysicalPlanMeta::new("Exchange"),
            input: materialized_cte(table_scan(1)),
            kind: FragmentKind::Merge,
            keys: vec![],
            ignore_exchange: false,
            allow_adjust_parallelism: true,
        });
        let distributed = optimize_distributed_fuse_pruning(&distributed, &eligible);
        let outer_exchange = Exchange::from_physical_plan(&distributed).unwrap();
        let cte = MaterializedCTE::from_physical_plan(&outer_exchange.input).unwrap();
        assert!(FuseBlockRead::check_physical_plan(&cte.input));
    }
}
