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

// Logs from this module will show up as "[COMPACT-HOOK] ...".
databend_common_tracing::register_module_tag!("[COMPACT-HOOK]");

use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::CompactionLimits;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_sql::plans::MaintenanceAuthPin;
use databend_common_sql::plans::MaintenanceTarget;
use databend_common_sql::plans::OptimizeCompactBlockPlan;
use databend_common_sql::plans::PinnedTableTarget;
use databend_common_sql::plans::ReclusterPlan;
use log::info;

use crate::interpreters::OptimizeCompactBlockInterpreter;
use crate::interpreters::ReclusterTableInterpreter;
use crate::interpreters::common::metrics_inc_compact_hook_compact_time_ms;
use crate::interpreters::common::metrics_inc_compact_hook_main_operation_time_ms;
use crate::interpreters::hook::table_hook_task::TableHookTarget;
use crate::interpreters::hook::table_hook_task::TableHookTask;
use crate::interpreters::hook::table_id_matches_target;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCachePolicy;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;

pub(crate) fn compact_after_write_enabled(ctx: &Arc<QueryContext>) -> bool {
    match ctx.get_settings().get_enable_compact_after_write() {
        Ok(false) => {
            info!("Auto compaction is disabled");
            false
        }
        Err(e) => {
            // swallow the exception, compaction hook should not prevent the main operation.
            log::warn!(
                "Failed to retrieve compaction settings, continuing without compaction: {}",
                e
            );
            false
        }
        Ok(true) => true,
    }
}

impl TableHookTask {
    pub(super) async fn execute_compact(&self) -> Result<()> {
        let ctx = self.ctx.clone();
        // Maintenance after the write: `CachePolicy::MAINTENANCE` for its reads, on the context
        // of the write, whose own reads are done by now.
        ctx.set_cache_policy(ctx.cache_policy().at_most(CachePolicy::MAINTENANCE));
        let op_name = &self.operation_name;
        // Hints are attached to the task's original table name. With no work, keep the
        // usual logging and metrics without resolving a maintenance target.
        let resolved_target = if ctx.get_compaction_num_block_hint(&self.target.table) == 0 {
            None
        } else {
            let Some(target) = self.target.resolve_compact(&ctx).await? else {
                return Ok(());
            };
            Some(target)
        };
        let compact_target = resolved_target.as_ref().unwrap_or(&self.target);

        metrics_inc_compact_hook_main_operation_time_ms(
            op_name,
            self.main_operation_start.elapsed().as_millis() as u64,
        );
        info!("Operation {op_name} completed successfully, starting table optimization job.");

        let compact_start_at = Instant::now();
        let compaction_num_block_hint = ctx.get_compaction_num_block_hint(&compact_target.table);
        info!(
            "Table {} requires compaction of {} blocks",
            compact_target.table, compaction_num_block_hint
        );
        if compaction_num_block_hint == 0 {
            return Ok(());
        }
        let compaction_limits = CompactionLimits {
            segment_limit: None,
            block_limit: Some(compaction_num_block_hint as usize),
        };

        // keep the original progress value
        let write_progress = ctx.get_write_progress();
        let write_progress_value = write_progress.as_ref().get_values();
        let scan_progress = ctx.get_scan_progress();
        let scan_progress_value = scan_progress.as_ref().get_values();
        let total_scan_value = ctx.get_total_scan_value();

        match compact_table(
            ctx.clone(),
            compact_target,
            compaction_limits,
            self.lock_opt.clone(),
        )
        .await
        {
            Ok(_) => {
                info!("Operation {op_name} and table optimization job completed successfully.");
            }
            Err(e) => {
                info!(
                    "Operation {op_name} completed but table optimization job failed: {:?}",
                    e
                );
            }
        }

        // reset the progress value
        write_progress.set(&write_progress_value);
        scan_progress.set(&scan_progress_value);
        ctx.restore_total_scan_value(&total_scan_value);
        metrics_inc_compact_hook_compact_time_ms(
            op_name,
            compact_start_at.elapsed().as_millis() as u64,
        );

        Ok(())
    }
}

/// compact the target table, will do optimize table actions, including:
///  - compact blocks
///  - re-cluster if the cluster keys are defined
///
/// `compact_target` must already be resolved by `execute_compact`.
async fn compact_table(
    ctx: Arc<QueryContext>,
    compact_target: &TableHookTarget,
    compaction_limits: CompactionLimits,
    lock_opt: LockTableOption,
) -> Result<()> {
    let settings = ctx.get_settings();

    // evict the table from cache
    ctx.evict_table_from_cache(
        &compact_target.catalog,
        &compact_target.database,
        &compact_target.table,
    )?;
    ctx.clear_table_meta_timestamps_cache();

    let compact_start = Instant::now();
    let mut skipped_busy_lock = false;
    let compact_result: Result<()> = async {
        // Scope the table lock to the compact stage so the subsequent recluster stage's own
        // commit-time table lock (`acquire_commit_lock`) never queues behind this revision.
        let _table_lock = match ctx
            .clone()
            .acquire_table_lock_by_id(&compact_target.catalog, compact_target.table_id, &lock_opt)
            .await
        {
            Ok(guard) => guard,
            Err(err)
                if lock_opt == LockTableOption::LockNoRetry
                    && err.code() == ErrorCode::TABLE_ALREADY_LOCKED =>
            {
                info!(
                    "Skip compact hook on {}.{} because table lock is busy: {}",
                    compact_target.database, compact_target.table, err
                );
                skipped_busy_lock = true;
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        let compact_block = OptimizeCompactBlockPlan {
            catalog: compact_target.catalog.clone(),
            database: compact_target.database.clone(),
            table: compact_target.table.clone(),
            pinned_target: MaintenanceAuthPin::pinned(PinnedTableTarget::table_id(
                compact_target.table_id,
            )),
            limit: compaction_limits.clone(),
        };
        let compact_interpreter = OptimizeCompactBlockInterpreter::try_create(
            ctx.clone(),
            compact_block,
            lock_opt.clone(),
        )?;
        compact_interpreter.run_compact().await?;
        Ok(())
    }
    .await;
    if skipped_busy_lock {
        return Ok(());
    }
    info!(
        event = "compact_hook.stage_finished",
        stage = "compact",
        catalog = compact_target.catalog.as_str(),
        database = compact_target.database.as_str(),
        table = compact_target.table.as_str(),
        elapsed_ms = compact_start.elapsed().as_millis() as u64,
        success = compact_result.is_ok(),
        error :? = compact_result.as_ref().err();
        "Compact hook stage finished"
    );
    compact_result?;

    {
        let table = ctx
            .get_table(
                &compact_target.catalog,
                &compact_target.database,
                &compact_target.table,
            )
            .await?;
        if !table_id_matches_target(
            "compact",
            Some(compact_target.table_id),
            table.get_id(),
            &compact_target.catalog,
            &compact_target.database,
            &compact_target.table,
        ) {
            return Ok(());
        }
        // do recluster.
        if table.cluster_key_meta().is_some() {
            let recluster_start = Instant::now();
            let recluster_result: Result<()> = async {
                // evict the table from cache
                ctx.evict_table_from_cache(
                    &compact_target.catalog,
                    &compact_target.database,
                    &compact_target.table,
                )?;
                // Spill is disabled to keep this synchronous hook fast (spilling adds
                // disk IO). Admission must then keep tasks inside the memory budget.
                // TODO: remove once the async hook is enabled.
                ctx.set_enable_sort_spill(false);
                let target = if is_materialized_view_engine(table.engine()) {
                    MaintenanceTarget::MaterializedView {
                        table_id: table.get_id(),
                    }
                } else {
                    MaintenanceTarget::Table
                };
                let recluster = ReclusterPlan {
                    catalog: compact_target.catalog.clone(),
                    database: compact_target.database.clone(),
                    table: compact_target.table.clone(),
                    target,
                    pinned_target: MaintenanceAuthPin::pinned(PinnedTableTarget::table_id(
                        compact_target.table_id,
                    )),
                    limit: Some(settings.get_auto_compaction_segments_limit()? as usize),
                    selection: None,
                    is_final: false,
                };
                let allow_segment_claims = lock_opt != LockTableOption::NoLock;
                let recluster_interpreter = ReclusterTableInterpreter::try_create(
                    ctx.clone(),
                    recluster,
                    allow_segment_claims,
                )?;
                recluster_interpreter.run_recluster().await?;
                Ok(())
            }
            .await;
            info!(
                event = "compact_hook.stage_finished",
                stage = "recluster",
                catalog = compact_target.catalog.as_str(),
                database = compact_target.database.as_str(),
                table = compact_target.table.as_str(),
                elapsed_ms = recluster_start.elapsed().as_millis() as u64,
                success = recluster_result.is_ok(),
                error :? = recluster_result.as_ref().err();
                "Compact hook stage finished"
            );
            recluster_result?;
        }
    }

    Ok(())
}

impl TableHookTarget {
    async fn resolve_compact(&self, ctx: &Arc<QueryContext>) -> Result<Option<Self>> {
        let Some(resolved) = self.resolve(ctx, "compact").await? else {
            return Ok(None);
        };

        move_compaction_hint_to_resolved_table(ctx, &self.table, &resolved.table);
        Ok(Some(resolved))
    }
}

fn move_compaction_hint_to_resolved_table(
    ctx: &Arc<QueryContext>,
    original_table: &str,
    resolved_table: &str,
) {
    if original_table == resolved_table {
        return;
    }

    let original_hint = ctx.get_compaction_num_block_hint(original_table);
    if original_hint == 0 {
        return;
    }

    let resolved_hint = ctx.get_compaction_num_block_hint(resolved_table);
    ctx.set_compaction_num_block_hint(resolved_table, resolved_hint.saturating_add(original_hint));
    ctx.set_compaction_num_block_hint(original_table, 0);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_move_compaction_hint_to_resolved_table() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;

        ctx.set_compaction_num_block_hint("old_table", 7);
        ctx.set_compaction_num_block_hint("new_table", 5);

        move_compaction_hint_to_resolved_table(&ctx, "old_table", "new_table");

        assert_eq!(ctx.get_compaction_num_block_hint("old_table"), 0);
        assert_eq!(ctx.get_compaction_num_block_hint("new_table"), 12);
        Ok(())
    }
}
