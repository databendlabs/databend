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
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::UpdateMultiTableMetaReq;
use databend_common_meta_app::schema::UpdateTableMetaReq;
use databend_common_meta_app::tenant::Tenant;
use databend_meta_client::types::MatchSeq;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Table;
use databend_storages_common_cache::TableSnapshot;
use databend_storages_common_session::TxnTableDelta;
use databend_storages_common_table_meta::meta::BlockHLL;
use databend_storages_common_table_meta::meta::BlockTopN;
use databend_storages_common_table_meta::readers::snapshot_reader::TableSnapshotAccessor;
use databend_storages_common_table_meta::table::is_fuse_backed_engine;
use log::info;
use log::warn;
use tokio::time::sleep;

use super::diff::SegmentsDiff;
use crate::FuseTable;
use crate::operations::is_write_schema_compatible;
use crate::operations::set_backoff;
use crate::statistics::merge_statistics;
use crate::statistics::reducers::deduct_statistics;

pub async fn commit_with_backoff(
    ctx: Arc<dyn TableContext>,
    tenant: &Tenant,
    mut req: UpdateMultiTableMetaReq,
) -> Result<()> {
    let catalog = ctx.get_default_catalog()?;
    let mut backoff = set_backoff(None, None, None);
    let mut retries = 0;

    // Compute segments diff for all tables before entering the retry loop.
    // This diff represents the actual changes made by the transaction (base -> txn_generated),
    // and remains constant across all retries.
    // Also cache the original snapshots for statistics merging.
    let (table_segments_diffs, table_original_snapshots) =
        compute_table_segments_diffs(ctx.clone(), &req).await?;
    // Snapshot counters may lack epochs or restart. Retry the same complete
    // transaction delta, recorded only after each write was successfully buffered.
    let table_deltas = ctx.txn_mgr().lock().take_table_deltas();

    loop {
        let ret = catalog
            .retryable_update_multi_table_meta(tenant, req.clone())
            .await?;
        let Err(update_failed_tbls) = ret else {
            // Retries can replace the buffered snapshots with merged snapshots.
            // Publish only the locations in the request that actually committed.
            write_snapshot_hints(ctx.as_ref(), &req).await;
            return Ok(());
        };
        // REFRESH publishes its block directory and index rows together. Replaying
        // just the segment delta onto another refresh would split that snapshot.
        if update_failed_tbls
            .iter()
            .any(|(_, _, meta)| meta.is_secondary_index_table())
        {
            return Err(ErrorCode::UnresolvableConflict(
                "Secondary index changed during REFRESH INDEX. Retry the transaction.",
            ));
        }
        let Some(duration) = backoff.next_backoff() else {
            return Err(ErrorCode::OCCRetryFailure(retry_too_many_msg(
                retries,
                backoff.start_time,
                update_failed_tbls,
            )));
        };
        sleep(duration).await;
        retries += 1;
        try_rebuild_req(
            ctx.clone(),
            &mut req,
            update_failed_tbls,
            &table_segments_diffs,
            &table_original_snapshots,
            &table_deltas,
        )
        .await?;
    }
}

// Like the hint write itself, operator initialization is best effort: metadata
// has already committed, so a hint failure must not turn COMMIT into an error.
async fn write_snapshot_hints(ctx: &dyn TableContext, req: &UpdateMultiTableMetaReq) {
    let storage_class = match ctx.get_settings().get_s3_storage_class() {
        Ok(storage_class) => storage_class,
        Err(e) => {
            warn!("Failed to initialize transaction snapshot hints: {e}");
            return;
        }
    };
    let tables = req
        .update_table_metas
        .iter()
        .map(|(update, info)| {
            (
                update.table_id,
                info.ident.seq,
                &update.new_table_meta,
                info.desc.as_str(),
            )
        })
        .chain(req.update_temp_tables.iter().map(|update| {
            (
                update.table_id,
                0,
                &update.new_table_meta,
                update.desc.as_str(),
            )
        }));
    for (table_id, seq, meta, desc) in tables {
        if !is_fuse_backed_engine(&meta.engine) {
            continue;
        }
        let table =
            match FuseTable::from_table_meta(table_id, seq, meta.clone(), storage_class, desc) {
                Ok(table) => table,
                Err(e) => {
                    warn!("Failed to initialize snapshot hint for table {table_id}: {e}");
                    continue;
                }
            };
        if let Some(location) = table.snapshot_loc() {
            FuseTable::write_last_snapshot_hint(
                ctx,
                &table.get_operator(),
                table.meta_location_generator(),
                &location,
                meta,
            )
            .await;
        }
    }
}

async fn compute_table_segments_diffs(
    ctx: Arc<dyn TableContext>,
    req: &UpdateMultiTableMetaReq,
) -> Result<(
    HashMap<u64, SegmentsDiff>,
    HashMap<u64, Option<Arc<TableSnapshot>>>,
)> {
    let txn_mgr = ctx.txn_mgr();
    let storage_class = ctx.get_settings().get_s3_storage_class()?;
    let mut table_segments_diffs = HashMap::new();
    let mut table_original_snapshots = HashMap::new();

    for (update_table_meta_req, table_info) in &req.update_table_metas {
        if update_table_meta_req
            .new_table_meta
            .is_secondary_index_table()
        {
            continue;
        }
        let tid = update_table_meta_req.table_id;
        let engine = update_table_meta_req.new_table_meta.engine.as_str();

        if !is_fuse_backed_engine(engine) {
            log::info!(
                "Skipping segments diff pre-compute for table {} with engine {}",
                tid,
                engine
            );
            continue;
        }

        // Read the base snapshot (snapshot at transaction begin)
        let base_snapshot_location = txn_mgr.lock().get_base_snapshot_location(tid);

        // Read the transaction-generated snapshot (original snapshot before any merge)
        let new_table = FuseTable::from_table_meta(
            update_table_meta_req.table_id,
            0,
            update_table_meta_req.new_table_meta.clone(),
            storage_class,
            table_info.desc.as_str(),
        )?;

        let base_snapshot = new_table
            .read_table_snapshot_with_location(base_snapshot_location)
            .await?;
        let new_snapshot = new_table.read_table_snapshot().await?;

        let base_segments = base_snapshot
            .as_ref()
            .map(|s| s.segments.as_slice())
            .unwrap_or(&[]);
        let new_segments = new_snapshot
            .as_ref()
            .map(|s| s.segments.as_slice())
            .unwrap_or(&[]);

        info!(
            "Computing segments diff for table {} (base: {} segments, txn: {} segments)",
            tid,
            base_segments.len(),
            new_segments.len()
        );

        let diff = SegmentsDiff::new(base_segments, new_segments);
        table_segments_diffs.insert(tid, diff);
        table_original_snapshots.insert(tid, new_snapshot);
    }

    Ok((table_segments_diffs, table_original_snapshots))
}

async fn try_rebuild_req(
    ctx: Arc<dyn TableContext>,
    req: &mut UpdateMultiTableMetaReq,
    update_failed_tbls: Vec<(u64, u64, TableMeta)>,
    table_segments_diffs: &HashMap<u64, SegmentsDiff>,
    table_original_snapshots: &HashMap<u64, Option<Arc<TableSnapshot>>>,
    table_deltas: &HashMap<u64, TxnTableDelta>,
) -> Result<()> {
    info!(
        "try_rebuild_req: update_failed_tbls={:?}",
        update_failed_tbls
    );
    let txn_mgr = ctx.txn_mgr();
    for (tid, seq, table_meta) in update_failed_tbls {
        if table_meta.engine == "STREAM" {
            return Err(ErrorCode::UnresolvableConflict(format!(
                "Concurrent transaction commit failed. Stream table {} has unresolvable conflicts.",
                tid
            )));
        }
        let storage_class = ctx.get_settings().get_s3_storage_class()?;
        let (_, table_info) = req
            .update_table_metas
            .iter()
            .find(|(meta, _)| meta.table_id == tid)
            .unwrap();
        let latest_table = FuseTable::from_table_meta(
            tid,
            seq,
            table_meta,
            storage_class,
            table_info.desc.as_str(),
        )?;
        let cluster_key_info = latest_table.cluster_key_info();
        let latest_snapshot = latest_table.read_table_snapshot().await?;
        let (update_table_meta_req, _) = req
            .update_table_metas
            .iter_mut()
            .find(|(meta, _)| meta.table_id == tid)
            .unwrap();

        let base_snapshot_location = txn_mgr.lock().get_base_snapshot_location(tid);
        let base_snapshot = latest_table
            .read_table_snapshot_with_location(base_snapshot_location.clone())
            .await?;

        // Transaction retries merge segment deltas directly, bypassing AppendGenerator.
        if let Some(Some(original)) = table_original_snapshots.get(&tid)
            && !is_write_schema_compatible(
                &original.schema,
                &latest_table.schema(),
                FuseTable::computes_stored_on_read(latest_table.get_table_info())?,
            )
        {
            return Err(ErrorCode::UnresolvableConflict(format!(
                "Physical schema changed during transaction for table {tid}"
            )));
        }

        // Get the pre-computed segments diff for this table (computed before retry loop)
        let segments_diff = table_segments_diffs.get(&tid).ok_or_else(|| {
            ErrorCode::Internal(format!("Missing segments diff for table {}", tid))
        })?;

        let Some(merged_segments) = segments_diff
            .clone()
            .apply(latest_snapshot.segments().to_vec())
        else {
            return Err(ErrorCode::UnresolvableConflict(format!(
                "Unresolvable conflict detected for table {}",
                tid
            )));
        };

        // Read the original transaction-generated snapshot from cache for statistics merging
        let new_snapshot = table_original_snapshots
            .get(&tid)
            .ok_or_else(|| {
                ErrorCode::Internal(format!("Missing original snapshot for table {}", tid))
            })?
            .clone();
        // Missing/overflowed transaction bookkeeping is unknown, not zero.
        // In particular, an epochless base no longer invalidates a known delta.
        let table_delta = table_deltas.get(&tid);
        let logical_change_delta = table_delta.and_then(|delta| delta.logical_change_delta);

        let base_summary = base_snapshot.summary();
        let txn_summary = new_snapshot.summary();
        let latest_summary = latest_snapshot.summary();
        let s = merge_statistics(txn_summary, &latest_summary, cluster_key_info.as_ref());
        let mut merged_summary = deduct_statistics(&s, &base_summary);

        {
            let txn_mgr_ref = ctx.txn_mgr();
            let txn_mgr = txn_mgr_ref.lock();
            if let Some(txn_begin_timestamp) =
                txn_mgr.get_table_txn_begin_timestamp(latest_table.get_id())
            {
                if let Some(latest_snapshot) = latest_snapshot.as_ref() {
                    let Some(latest_snapshot_timestamp) = latest_snapshot.timestamp else {
                        return Err(ErrorCode::UnresolvableConflict(format!(
                        "Table {} snapshot lacks required timestamp. This table was created with a significantly outdated version that is no longer directly supported by the current version and requires migration.
                         Please contact us at https://www.databend.com/contact-us/ or email hi@databend.com",
                        tid
                    )));
                    };

                    // By enforcing txn_begin_timestamp >= latest_snapshot_timestamp, we ensure that
                    // vacuum operations won't remove table data (segment, blocks, etc.) that newly
                    // created in the current active transaction.

                    // In the current transaction, all the newly created table data (segments, blocks, etc.)
                    // has timestamps that are greater than or equal to txn_begin_timestamp, but the
                    // final snapshot which contains those data (and is yet to be committed) may have a timestamp
                    // that is larger than txn_begin_timestamp.

                    // To maintain vacuum safety, we must ensure that if the latest snapshot's timestamp
                    // (latest_snapshot_timestamp) is larger than txn_begin_timestamp, we abort the transaction
                    // to prevent potential data loss during vacuum operations.

                    // Example:
                    // session1:                                      session2:                    session3:
                    // begin;
                    // -- newly created table data
                    // -- timestamped as A
                    // insert into t values (1);
                    //                                              -- new snapshot S's ts is B
                    //                                              insert into t values (2);
                    //                                                                             -- using S as gc root
                    //                                                                             -- if B > A, then newly created table data
                    //                                                                             -- in session1 will be purged
                    //                                                                             call fuse_vacuum2('db', 't');
                    // -- while merging with S
                    // -- if A < B, this txn should abort
                    // commit;

                    if txn_begin_timestamp < latest_snapshot_timestamp {
                        return Err(ErrorCode::SnapshotTimestampConflict(format!(
                            "Snapshot timestamp conflict for table {}: txn started with logical timestamp {}, which is less than the latest table timestamp {}. Transaction must be aborted.",
                            tid, txn_begin_timestamp, latest_snapshot_timestamp
                        )));
                    }
                }
            }
        }

        // Replay the same statement-local statistics as CommitSink's own retry.
        // Never merge the full transaction HLL or add a previous retry's result.
        // Unlike the logical delta, missing statistics are a known zero.
        let empty_column_hlls = BlockHLL::new();
        let (column_hlls, statistics_row_count) = table_delta
            .map_or((&empty_column_hlls, 0), |delta| {
                (&delta.column_hlls, delta.statistics_row_count)
            });
        let table_meta_timestamps =
            ctx.get_table_meta_timestamps(latest_table.as_ref(), latest_snapshot.clone())?;
        let stats_gen = latest_table
            .generate_table_stats(
                &latest_snapshot,
                column_hlls,
                statistics_row_count,
                &BlockTopN::new(),
                false,
                table_meta_timestamps.segment_block_timestamp,
                CachePolicy::DEFAULT,
            )
            .await?;
        let stats_location = stats_gen.table_statistics_location();
        merged_summary.additional_stats_meta = stats_gen.additional_stats_meta();

        let mut merged_snapshot = TableSnapshot::try_new(
            Some(seq),
            latest_snapshot.clone(),
            latest_table.schema().as_ref().clone(),
            merged_summary,
            merged_segments,
            latest_table.cluster_key_info(),
            stats_location,
            table_meta_timestamps,
        )?;
        // Missing/overflowed bookkeeping must not become a trusted zero. This
        // fallback protects epoch-aware readers, not unrestricted old-reader
        // mixed mode: an older writer may recreate zero counters afterward.
        match logical_change_delta {
            Some((updated, deleted)) => merged_snapshot.add_logical_change_delta(updated, deleted),
            None => merged_snapshot.invalidate_logical_change_counters(),
        }
        merged_snapshot.ensure_segments_unique()?;
        let has_unmaterialized_stored = new_snapshot.as_ref().is_some_and(|txn_snap| {
            txn_snap.summary.block_count > 0
                && latest_table.schema().fields().iter().any(|f| {
                    matches!(
                        f.computed_expr(),
                        Some(databend_common_expression::ComputedExpr::Stored(_))
                    ) && txn_snap
                        .schema
                        .fields()
                        .iter()
                        .all(|tf| tf.column_id != f.column_id)
                })
        });
        let merged_snapshot = if has_unmaterialized_stored {
            merged_snapshot.with_format_version(TableSnapshot::UNMATERIALIZED_STORED_VERSION)
        } else {
            merged_snapshot
        };

        // write snapshot
        let dal = latest_table.get_operator();
        let location_generator = &latest_table.meta_location_generator;
        let location = location_generator
            .gen_snapshot_location(&merged_snapshot.snapshot_id, merged_snapshot.format_version)?;
        dal.write(&location, merged_snapshot.to_bytes()?).await?;

        // build new table meta
        let new_table_meta = FuseTable::build_new_table_meta(
            &latest_table.table_info.meta,
            &location,
            &merged_snapshot,
        );
        let table_id = latest_table.table_info.ident.table_id;
        let table_version = latest_table.table_info.ident.seq;

        let req = UpdateTableMetaReq {
            table_id,
            seq: MatchSeq::Exact(table_version),
            new_table_meta,
            base_snapshot_location: latest_table.snapshot_loc(),
            // Preserve the transaction's original object timestamp. Rebuilding the snapshot does
            // not rewrite its blocks or segments, so replacing this with a newer timestamp would
            // allow GC to race with objects created earlier in the transaction.
            lvt_check: update_table_meta_req.lvt_check.clone(),
        };
        *update_table_meta_req = req;
    }
    Ok(())
}

fn retry_too_many_msg(
    retries: u32,
    start_time: Instant,
    update_failed_tbls: Vec<(u64, u64, TableMeta)>,
) -> String {
    format!(
        "Transaction aborted after retries({} times, {} ms). The table_ids that failed to update: {:?}",
        retries,
        Instant::now().duration_since(start_time).as_millis(),
        update_failed_tbls
            .into_iter()
            .map(|(tid, _, _)| tid)
            .collect::<Vec<_>>()
    )
}
