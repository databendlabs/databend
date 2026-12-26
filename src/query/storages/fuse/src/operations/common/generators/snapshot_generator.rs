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
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableInfo;
use databend_storages_common_session::TxnManagerRef;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use log::info;

use crate::FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD;
use crate::operations::common::ConflictResolveContext;
use crate::statistics::TableStatsGenerator;

#[async_trait::async_trait]
pub trait SnapshotGenerator {
    /// Convert to `Any`, to enable dynamic casting.
    fn as_any(&self) -> &dyn Any;

    fn set_conflict_resolve_context(&mut self, _ctx: ConflictResolveContext) {}

    fn set_logical_change_delta(&mut self, _updated_rows: u64, _deleted_rows: u64) {}

    fn logical_change_delta(&self, _previous: &Option<Arc<TableSnapshot>>) -> (u64, u64) {
        (0, 0)
    }

    fn skip_auto_vacuum(&self) -> bool {
        false
    }

    /// Validates refreshed table metadata before retrying a commit (e.g. rejects concurrent index DDL).
    fn validate_commit(&self, _table_info: &TableInfo) -> Result<()> {
        Ok(())
    }

    /// Returns true if rebasing against `previous` leaves no effective segment mutations
    /// to publish (e.g. every refreshed segment was concurrently replaced or removed).
    fn is_noop_against(&self, _previous: &Option<Arc<TableSnapshot>>) -> bool {
        false
    }

    fn generate_new_snapshot(
        &self,
        table_info: &TableInfo,
        cluster_key_info: Option<ClusterKeyInfo>,
        previous: Option<Arc<TableSnapshot>>,
        txn_mgr: TxnManagerRef,
        table_meta_timestamps: TableMetaTimestamps,
        table_stats_gen: TableStatsGenerator,
    ) -> Result<TableSnapshot> {
        let mut snapshot = self.do_generate_new_snapshot(
            table_info,
            cluster_key_info,
            &previous,
            table_meta_timestamps,
            table_stats_gen,
        )?;
        let (updated_rows, deleted_rows) = self.logical_change_delta(&previous);
        snapshot.add_logical_change_delta(updated_rows, deleted_rows);
        decorate_snapshot(&mut snapshot, txn_mgr, previous, table_info.ident.table_id)?;
        Ok(snapshot)
    }

    fn do_generate_new_snapshot(
        &self,
        table_info: &TableInfo,
        cluster_key_info: Option<ClusterKeyInfo>,
        previous: &Option<Arc<TableSnapshot>>,
        table_meta_timestamps: TableMetaTimestamps,
        table_stats_gen: TableStatsGenerator,
    ) -> Result<TableSnapshot>;
}

pub fn decorate_snapshot(
    snapshot: &mut TableSnapshot,
    txn_mgr: TxnManagerRef,
    previous: Option<Arc<TableSnapshot>>,
    table_id: u64,
) -> Result<()> {
    let has_pending_transactional_mutations = {
        let guard = txn_mgr.lock();
        // NOTE:
        // When generating a new snapshot for a mutation of table for the first time,
        // there is no buffered table ID inside txn_mgr for this table.
        guard.is_active() && guard.get_table_from_buffer_by_id(table_id).is_some()
    };

    if has_pending_transactional_mutations {
        // Adjust the `prev_snapshot_id` of the newly created snapshot to match the
        // `prev_snapshot_id` of the table when it first appeared in the transaction.
        let previous_of_previous = previous.as_ref().and_then(|prev| prev.prev_snapshot_id);
        snapshot.prev_snapshot_id = previous_of_previous;
    }
    Ok(())
}

pub(crate) fn set_compaction_num_block_hint(
    ctx: &dyn TableContext,
    table_info: &TableInfo,
    imperfect_count: u64,
) {
    if let Err(e) = try_set_compaction_num_block_hint(ctx, table_info, imperfect_count) {
        log::warn!("set_compaction_num_block_hint failed: {}", e);
    }
}

pub(crate) fn try_set_compaction_num_block_hint(
    ctx: &dyn TableContext,
    table_info: &TableInfo,
    imperfect_count: u64,
) -> Result<()> {
    try_set_maintenance_hint(ctx, table_info, imperfect_count, false)
}

/// As [`set_compaction_num_block_hint`], after a write whose blocks may overlap others in the
/// cluster key, which only a recluster merges, though they are full: `overlapping` asks for
/// maintenance below the threshold of imperfect blocks too, unless it is turned off.
pub(crate) fn set_maintenance_hint(
    ctx: &dyn TableContext,
    table_info: &TableInfo,
    imperfect_count: u64,
    overlapping: bool,
) {
    if let Err(e) = try_set_maintenance_hint(ctx, table_info, imperfect_count, overlapping) {
        log::warn!("set_maintenance_hint failed: {}", e);
    }
}

fn try_set_maintenance_hint(
    ctx: &dyn TableContext,
    table_info: &TableInfo,
    imperfect_count: u64,
    overlapping: bool,
) -> Result<()> {
    // check if need to auto compact
    // the algorithm is: if the number of imperfect blocks is greater than the threshold, then auto compact.
    // the threshold is set by the table option `auto_compaction_imperfect_blocks_threshold`.
    // If the table option is not set, fall back to the setting.
    let auto_compaction_imperfect_blocks_threshold = match table_info
        .options()
        .get(FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD)
    {
        Some(value) => value.parse::<u64>()?,
        None => ctx
            .get_settings()
            .get_auto_compaction_imperfect_blocks_threshold()?,
    };

    // 0 means auto compaction after write is disabled.
    if auto_compaction_imperfect_blocks_threshold == 0 {
        return Ok(());
    }

    let compact_num_block_hint = if imperfect_count >= auto_compaction_imperfect_blocks_threshold {
        // If imperfect_count is larger, SLIGHTLY increase the number of blocks
        // eligible for auto-compaction, this adjustment is intended to help reduce
        // fragmentation over time.
        std::cmp::min(
            imperfect_count,
            (auto_compaction_imperfect_blocks_threshold as f64 * 1.5).ceil() as u64,
        )
    } else if overlapping {
        // The compaction takes the few imperfect blocks, the recluster the overlap.
        imperfect_count.max(1)
    } else {
        return Ok(());
    };
    info!("set compact_num_block_hint to {compact_num_block_hint}");
    ctx.set_compaction_num_block_hint(table_info.name.as_str(), compact_num_block_hint);
    Ok(())
}
