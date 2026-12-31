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

//! Post-pruning adaptive local execution collapse for cluster queries (shared across FUSE Native
//! and external catalog tables such as Iceberg, Parquet, and Hive).
//!
//! When CBO plans a query on a multi-node cluster before storage pruning, it wraps distributed
//! table scans in `Exchange(Merge)` fragments. After synchronous partition/manifest pruning,
//! point lookups, narrow date-window queries, and heavily pruned scans often survive with only
//! a few megabytes (`<= MAX_LOCAL_COLLAPSE_READ_BYTES`) and zero cross-node `GlobalHash` or
//! `Broadcast` shuffles. Collapsing pure `Exchange(Merge)` read plans to `build_local_pipeline`
//! on the coordinator eliminates Flight `commit_actions` RPC round-trips, plan serialization,
//! and distributed exchange teardown while leaving `EXPLAIN` output untouched.

use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::table_context::TableContext;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_storages_fuse::FuseLazyPartInfo;
use databend_storages_common_table_meta::table::is_fuse_backed_engine;

use crate::physical_plans::AggregateExpand;
use crate::physical_plans::AggregateFinal;
use crate::physical_plans::AggregatePartial;
use crate::physical_plans::ConstantTableScan;
use crate::physical_plans::EvalScalar;
use crate::physical_plans::Exchange;
use crate::physical_plans::Filter;
use crate::physical_plans::FinalTopNPlan;
use crate::physical_plans::HashJoin;
use crate::physical_plans::Limit;
use crate::physical_plans::PartialTopNPlan;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanCast;
use crate::physical_plans::ProjectSet;
use crate::physical_plans::RangeJoin;
use crate::physical_plans::Sort;
use crate::physical_plans::SortStep;
use crate::physical_plans::TableScan;
use crate::physical_plans::UnionAll;
use crate::physical_plans::Window;
use crate::physical_plans::WindowPartition;
use crate::sessions::QueryContext;

const MAX_LOCAL_COLLAPSE_READ_BYTES: usize = 32 * 1024 * 1024;
const MAX_LOCAL_COLLAPSE_READ_ROWS: usize = 500_000;

#[derive(Default)]
struct CollapseSummary {
    table_scans: usize,
    merge_exchanges: usize,
    read_bytes: usize,
    read_rows: usize,
}

pub(crate) fn try_collapse_to_local_plan(
    ctx: &QueryContext,
    plan: &PhysicalPlan,
) -> Option<PhysicalPlan> {
    if !plan.is_distributed_plan() || plan.is_warehouse_distributed_plan() {
        return None;
    }
    if ctx.broadcast_registry().has_broadcasts() {
        return None;
    }

    let mut summary = CollapseSummary::default();
    if !inspect_plan_for_local_collapse(plan, &mut summary) {
        return None;
    }
    if summary.table_scans == 0
        || summary.merge_exchanges == 0
        || summary.read_bytes > MAX_LOCAL_COLLAPSE_READ_BYTES
        || summary.read_rows > MAX_LOCAL_COLLAPSE_READ_ROWS
    {
        return None;
    }

    let collapsed = strip_merge_exchanges(plan);
    (!collapsed.is_distributed_plan()).then_some(collapsed)
}

fn is_eligible_storage_table_scan(scan: &TableScan) -> bool {
    let DataSourceInfo::TableSource(table_info) = &scan.source.source_info else {
        return false;
    };
    if !matches!(
        table_info.db_type,
        DatabaseType::NormalDB | DatabaseType::SharedDB
    ) {
        return false;
    }
    let engine = table_info.meta.engine.as_str();
    let shared_storage = is_fuse_backed_engine(engine)
        || matches!(
            engine.to_ascii_uppercase().as_str(),
            "ICEBERG" | "PARQUET" | "HIVE"
        );
    if !shared_storage {
        return false;
    }
    if matches!(
        scan.source.parts.kind,
        PartitionsShuffleKind::BroadcastCluster | PartitionsShuffleKind::BroadcastWarehouse
    ) {
        return false;
    }
    if scan
        .source
        .parts
        .partitions
        .first()
        .is_some_and(|p| p.as_any().is::<FuseLazyPartInfo>())
    {
        return false;
    }
    if scan.internal_column.is_some()
        || scan.source.internal_columns.is_some()
        || scan.source.base_block_ids.is_some()
    {
        return false;
    }
    true
}

#[recursive::recursive]
fn inspect_plan_for_local_collapse(plan: &PhysicalPlan, summary: &mut CollapseSummary) -> bool {
    if let Some(exchange) = Exchange::from_physical_plan(plan) {
        if exchange.kind != FragmentKind::Merge
            || !exchange.keys.is_empty()
            || !exchange.allow_adjust_parallelism
            || exchange.ignore_exchange
        {
            return false;
        }
        summary.merge_exchanges += 1;
        return inspect_plan_for_local_collapse(&exchange.input, summary);
    }

    if let Some(scan) = TableScan::from_physical_plan(plan) {
        if !is_eligible_storage_table_scan(scan) {
            return false;
        }
        summary.table_scans += 1;
        summary.read_bytes = summary
            .read_bytes
            .saturating_add(scan.source.statistics.read_bytes);
        summary.read_rows = summary
            .read_rows
            .saturating_add(scan.source.statistics.read_rows);
        return summary.read_bytes <= MAX_LOCAL_COLLAPSE_READ_BYTES
            && summary.read_rows <= MAX_LOCAL_COLLAPSE_READ_ROWS;
    }

    if let Some(agg_final) = AggregateFinal::from_physical_plan(plan) {
        if agg_final.global_shuffled {
            return false;
        }
        return inspect_plan_for_local_collapse(&agg_final.input, summary);
    }

    if let Some(hash_join) = HashJoin::from_physical_plan(plan) {
        if hash_join.broadcast_id.is_some()
            || hash_join.broadcast_right_sync_id.is_some()
            || hash_join.broadcast_row_id_offset.is_some()
        {
            return false;
        }
        return plan
            .children()
            .all(|child| inspect_plan_for_local_collapse(child, summary));
    }

    if let Some(sort) = Sort::from_physical_plan(plan) {
        if !matches!(sort.step, SortStep::Single) || sort.broadcast_id.is_some() {
            return false;
        }
        return inspect_plan_for_local_collapse(&sort.input, summary);
    }

    let allowed_operator = Filter::from_physical_plan(plan).is_some()
        || EvalScalar::from_physical_plan(plan).is_some()
        || AggregatePartial::from_physical_plan(plan).is_some()
        || AggregateExpand::from_physical_plan(plan).is_some()
        || RangeJoin::from_physical_plan(plan).is_some()
        || PartialTopNPlan::from_physical_plan(plan).is_some()
        || FinalTopNPlan::from_physical_plan(plan).is_some()
        || Limit::from_physical_plan(plan).is_some()
        || UnionAll::from_physical_plan(plan).is_some()
        || ProjectSet::from_physical_plan(plan).is_some()
        || Window::from_physical_plan(plan).is_some()
        || WindowPartition::from_physical_plan(plan).is_some()
        || ConstantTableScan::from_physical_plan(plan).is_some();

    if !allowed_operator {
        return false;
    }

    plan.children()
        .all(|child| inspect_plan_for_local_collapse(child, summary))
}

#[recursive::recursive]
fn strip_merge_exchanges(plan: &PhysicalPlan) -> PhysicalPlan {
    if let Some(exchange) = Exchange::from_physical_plan(plan)
        && exchange.kind == FragmentKind::Merge
    {
        return strip_merge_exchanges(&exchange.input);
    }
    let children: Vec<PhysicalPlan> = plan.children().map(strip_merge_exchanges).collect();
    if children.is_empty() {
        plan.clone()
    } else {
        plan.derive(children)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use databend_common_catalog::plan::BlockMetaOptions;
    use databend_common_catalog::plan::DataSourceInfo;
    use databend_common_catalog::plan::DataSourcePlan;
    use databend_common_catalog::plan::PartStatistics;
    use databend_common_catalog::plan::Partitions;
    use databend_common_catalog::plan::PartitionsShuffleKind;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::NumberDataType;
    use databend_common_meta_app::schema::CatalogInfo;
    use databend_common_meta_app::schema::DatabaseType;
    use databend_common_meta_app::schema::TableIdent;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::schema::TableMeta;
    use databend_common_sql::executor::physical_plans::FragmentKind;

    use super::*;
    use crate::physical_plans::PhysicalPlanMeta;
    use crate::test_kits::TestFixture;

    fn make_scan(
        engine: &str,
        shuffle: PartitionsShuffleKind,
        read_rows: usize,
        read_bytes: usize,
    ) -> PhysicalPlan {
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "a",
            TableDataType::Number(NumberDataType::Int64),
        )]));
        let table_info = TableInfo {
            ident: TableIdent::new(1, 1),
            desc: "'default'.'t'".to_string(),
            name: "t".to_string(),
            meta: TableMeta {
                schema: schema.clone(),
                engine: engine.to_string(),
                ..Default::default()
            },
            catalog_info: Arc::new(CatalogInfo::default()),
            db_type: DatabaseType::NormalDB,
        };
        let source = DataSourcePlan {
            source_info: DataSourceInfo::TableSource(table_info),
            output_schema: schema,
            parts: Partitions::create(shuffle, vec![]),
            statistics: PartStatistics::new_exact(read_rows, read_bytes, 1, 1),
            description: String::new(),
            tbl_args: None,
            push_downs: None,
            internal_columns: None,
            base_block_ids: None,
            block_meta_options: BlockMetaOptions::default(),
            table_index: 0,
            scan_id: 0,
        };
        TableScan::create(
            0,
            BTreeMap::from([("a".to_string(), "0".to_string())]),
            Box::new(source),
            Some(0),
            None,
            None,
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_local_collapse_strips_merge_for_small_fuse_and_iceberg_and_rejects_shuffle_or_system()
     {
        let fixture = TestFixture::setup().await.unwrap();
        let ctx = fixture.new_query_ctx().await.unwrap();

        for engine in ["FUSE", "ICEBERG"] {
            let small_merge =
                Exchange::merge(make_scan(engine, PartitionsShuffleKind::Mod, 10_000, 1024));
            let collapsed = try_collapse_to_local_plan(ctx.as_ref(), &small_merge)
                .expect("small pure Merge plan should collapse locally");
            assert!(!collapsed.is_distributed_plan());
        }

        // Large scan above 32 MiB must stay distributed.
        let large_merge = Exchange::merge(make_scan(
            "ICEBERG",
            PartitionsShuffleKind::Mod,
            100_000,
            64 * 1024 * 1024,
        ));
        assert!(try_collapse_to_local_plan(ctx.as_ref(), &large_merge).is_none());

        // System engine tables (e.g. `system.configs` per-node inspection) must NEVER collapse.
        let system_merge =
            Exchange::merge(make_scan("SYSTEM", PartitionsShuffleKind::Mod, 10, 128));
        assert!(try_collapse_to_local_plan(ctx.as_ref(), &system_merge).is_none());

        // Non-Merge hash exchange must NEVER collapse.
        let hash_exchange = PhysicalPlan::new(Exchange {
            meta: PhysicalPlanMeta::new("Exchange"),
            input: make_scan("FUSE", PartitionsShuffleKind::Mod, 100, 1024),
            kind: FragmentKind::Normal,
            keys: vec![],
            ignore_exchange: false,
            allow_adjust_parallelism: true,
        });
        assert!(try_collapse_to_local_plan(ctx.as_ref(), &hash_exchange).is_none());

        // `Exchange::MergeSort` (`FragmentKind::Merge` with `allow_adjust_parallelism = false`)
        // and multi-stage distributed `SortStep::{Partial, Final}` must NEVER collapse locally.
        let merge_sort_exchange = PhysicalPlan::new(Exchange {
            meta: PhysicalPlanMeta::new("Exchange"),
            input: make_scan("FUSE", PartitionsShuffleKind::Mod, 100, 1024),
            kind: FragmentKind::Merge,
            keys: vec![],
            ignore_exchange: false,
            allow_adjust_parallelism: false,
        });
        assert!(try_collapse_to_local_plan(ctx.as_ref(), &merge_sort_exchange).is_none());

        let distributed_partial_sort = Exchange::merge(PhysicalPlan::new(Sort {
            meta: PhysicalPlanMeta::new("Sort"),
            input: make_scan("FUSE", PartitionsShuffleKind::Mod, 100, 1024),
            order_by: vec![],
            limit: None,
            step: SortStep::Partial,
            pre_projection: None,
            broadcast_id: None,
            enable_fixed_rows: false,
            stat_info: None,
        }));
        assert!(try_collapse_to_local_plan(ctx.as_ref(), &distributed_partial_sort).is_none());

        // Active broadcast registrations must reject local collapse WITHOUT draining or resetting
        // `ctx.broadcast_registry()`, so subsequent `build_distributed_pipeline` calls still emit
        // all registered broadcast fragments.
        let small_merge =
            Exchange::merge(make_scan("ICEBERG", PartitionsShuffleKind::Mod, 100, 1024));
        let allocated_id = ctx.broadcast_registry().next_broadcast_id();
        assert_eq!(allocated_id, 0);
        assert!(ctx.broadcast_registry().has_broadcasts());
        assert!(try_collapse_to_local_plan(ctx.as_ref(), &small_merge).is_none());
        assert!(
            ctx.broadcast_registry().has_broadcasts(),
            "try_collapse_to_local_plan must never drain or reset broadcast_registry"
        );
    }
}
