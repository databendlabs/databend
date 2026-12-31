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

//! Concurrent multi-table partition pruning (`read_partitions`) during root physical-plan
//! lowering for both FUSE Native and external catalog tables (Iceberg, Parquet, Hive).
//!
//! Without prefetching, `PhysicalPlanBuilder` recurses down join trees sequentially and awaits
//! each leaf `table.read_partitions(...)` one by one (`T_1 + T_2 + ... + T_k` S3 metadata RTTs
//! on star/snowflake joins). Prefetching launches eligible `read_partitions` tasks concurrently
//! (`buffer_unordered(MAX_CONCURRENT_SCAN_PREFETCH)`) while `build_table_scan` consumes the
//! preloaded `(PartStatistics, Partitions)` in deterministic tree-walk order so query-result-cache
//! SHA256 registration, scan progress counters, and `Metadata` state remain 100% deterministic.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_sql::ColumnSet;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::plans::PhysicalRelOperator;
use databend_storages_common_table_meta::table::is_fuse_backed_engine;
use futures::StreamExt;
use futures::stream;

use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::physical_table_scan::PreparedTableScan;

const MAX_CONCURRENT_SCAN_PREFETCH: usize = 16;

pub(crate) type PrefetchedScanResult = Result<(PartStatistics, Partitions)>;
pub(crate) type PrefetchedScanEntry = (ColumnSet, PrefetchedScanResult);
pub(crate) type PrefetchedScanMap = HashMap<usize, VecDeque<PrefetchedScanEntry>>;
type ScanPrefetchOutput = (usize, usize, ColumnSet, PrefetchedScanResult);
type PrefetchTableKey = (String, u64, u64, String);

fn prefetch_table_key(table: &dyn Table) -> PrefetchTableKey {
    let info = table.get_table_info();
    (
        info.catalog_info.catalog_name().to_string(),
        info.ident.table_id,
        info.ident.seq,
        info.desc.clone(),
    )
}

struct ScanPrefetchTask {
    scan_id: usize,
    pruned_columns: ColumnSet,
    table: Arc<dyn Table>,
    push_downs: PushDownInfo,
}

fn is_prefetch_eligible_table(table: &dyn Table) -> bool {
    let info = table.get_table_info();
    if !matches!(
        info.db_type,
        DatabaseType::NormalDB | DatabaseType::SharedDB
    ) {
        return false;
    }
    is_fuse_backed_engine(table.engine())
        || matches!(
            table.engine().to_ascii_uppercase().as_str(),
            "ICEBERG" | "PARQUET" | "HIVE"
        )
}

fn has_constant_false_filter(push_downs: &PushDownInfo) -> bool {
    matches!(
        &push_downs.filters,
        Some(Filters {
            filter: RemoteExpr::Constant {
                scalar: Scalar::Boolean(false),
                ..
            },
            ..
        })
    )
}

impl PhysicalPlanBuilder {
    #[recursive::recursive]
    fn count_and_check_prefetch_tree(s_expr: &PExpr) -> Option<usize> {
        match s_expr.plan() {
            PhysicalRelOperator::Scan(scan) => {
                if scan.is_lazy_table {
                    return None;
                }
                Some(1)
            }
            PhysicalRelOperator::Mutation(_)
            | PhysicalRelOperator::MutationSource(_)
            | PhysicalRelOperator::RecursiveCteScan(_) => None,
            _ => {
                let mut total = 0;
                for child in s_expr.children() {
                    total += Self::count_and_check_prefetch_tree(child)?;
                }
                Some(total)
            }
        }
    }

    #[recursive::recursive]
    fn collect_scan_prefetch_tasks(
        &self,
        s_expr: &PExpr,
        required: &ColumnSet,
        seen_tables: &mut HashSet<PrefetchTableKey>,
        tasks: &mut Vec<ScanPrefetchTask>,
    ) -> Result<()> {
        match s_expr.plan() {
            PhysicalRelOperator::Scan(scan) => {
                let PreparedTableScan {
                    scan: pruned_scan,
                    project_internal_columns,
                    table,
                    mut push_downs,
                    ..
                } = self.prepare_table_scan(scan, required, false)?;
                if !is_prefetch_eligible_table(table.as_ref()) {
                    return Ok(());
                }
                // Prefetch at most the first scan of each distinct underlying table (`Metadata`
                // assigns a separate `table_index` per FROM alias on self-joins) so repeated
                // scans hit the populated per-table prune/manifest cache instead of racing cold.
                if !seen_tables.insert(prefetch_table_key(table.as_ref())) {
                    return Ok(());
                }
                if !project_internal_columns.is_empty() {
                    push_downs.add_internal_column_dependencies(
                        &table.schema_with_stream(),
                        project_internal_columns.values(),
                    )?;
                }
                tasks.push(ScanPrefetchTask {
                    scan_id: pruned_scan.scan_id,
                    pruned_columns: pruned_scan.columns,
                    table,
                    push_downs,
                });
                Ok(())
            }
            PhysicalRelOperator::Sequence(_) => {
                let left_child = s_expr.child(0)?;
                if let PhysicalRelOperator::MaterializedCTE(cte) = left_child.plan()
                    && let Some(cte_required) = self.cte_required_columns.get(&cte.cte_name)
                {
                    self.collect_scan_prefetch_tasks(
                        left_child.child(0)?,
                        cte_required,
                        seen_tables,
                        tasks,
                    )?;
                }
                self.collect_scan_prefetch_tasks(s_expr.child(1)?, required, seen_tables, tasks)
            }
            PhysicalRelOperator::MaterializedCTE(cte) => {
                if let Some(cte_required) = self.cte_required_columns.get(&cte.cte_name) {
                    self.collect_scan_prefetch_tasks(
                        s_expr.child(0)?,
                        cte_required,
                        seen_tables,
                        tasks,
                    )?;
                }
                Ok(())
            }
            _ => {
                let children_req = self.derive_children_required_columns(s_expr, required)?;
                for (idx, child_req) in children_req.into_iter().enumerate() {
                    self.collect_scan_prefetch_tasks(
                        s_expr.child(idx)?,
                        &child_req,
                        seen_tables,
                        tasks,
                    )?;
                }
                Ok(())
            }
        }
    }

    pub(crate) async fn prefetch_multi_table_scans(
        &mut self,
        s_expr: &PExpr,
        required: &ColumnSet,
    ) {
        if self.mutation_build_info.is_some() || self.in_recursive_cte {
            return;
        }
        let Some(scan_count) = Self::count_and_check_prefetch_tree(s_expr) else {
            return;
        };
        if scan_count < 2 {
            return;
        }

        let mut seen_tables = HashSet::with_capacity(scan_count);
        let mut tasks = Vec::with_capacity(scan_count);
        if self
            .collect_scan_prefetch_tasks(s_expr, required, &mut seen_tables, &mut tasks)
            .is_err()
            || tasks.len() < 2
        {
            return;
        }

        let ctx = self.ctx.clone();
        let dry_run = self.dry_run;
        let concurrency = MAX_CONCURRENT_SCAN_PREFETCH.min(tasks.len()).max(1);
        let mut results: Vec<ScanPrefetchOutput> = stream::iter(tasks.into_iter().enumerate())
            .map(|(order_idx, task)| {
                let ctx = ctx.clone();
                async move {
                    let res = if has_constant_false_filter(&task.push_downs) {
                        Ok((PartStatistics::default(), Partitions::default()))
                    } else {
                        task.table
                            .read_partitions(ctx, Some(task.push_downs), dry_run)
                            .await
                    };
                    (order_idx, task.scan_id, task.pruned_columns, res)
                }
            })
            .buffer_unordered(concurrency)
            .collect()
            .await;

        results.sort_unstable_by_key(|(order_idx, _, _, _)| *order_idx);
        for (_, scan_id, pruned_columns, res) in results {
            self.prefetched_scans
                .entry(scan_id)
                .or_default()
                .push_back((pruned_columns, res));
        }
    }

    pub(crate) fn take_prefetched_scan(
        &mut self,
        scan_id: usize,
        pruned_columns: &ColumnSet,
    ) -> Option<Result<(PartStatistics, Partitions)>> {
        let queue = self.prefetched_scans.get_mut(&scan_id)?;
        let matches = queue
            .front()
            .is_some_and(|(cols, _)| cols == pruned_columns);
        if !matches {
            queue.pop_front();
            return None;
        }
        queue.pop_front().map(|(_, res)| res)
    }
}
