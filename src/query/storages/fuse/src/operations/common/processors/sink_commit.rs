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

// Logs from this module will show up as "[SINK-COMMIT] ...".
databend_common_tracing::register_module_tag!("[SINK-COMMIT]");

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_license::license::Feature::Vacuum;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableLvtCheck;
use databend_common_meta_app::schema::TruncateTableReq;
use databend_common_meta_app::schema::UpdateMultiTableMetaReq;
use databend_common_meta_app::schema::UpdateStreamMetaReq;
use databend_common_meta_app::schema::UpsertTableCopiedFileReq;
use databend_common_metrics::storage::*;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_sql::TtlBinding;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::TruncateMode;
use databend_enterprise_features::vacuum::VacuumHandler;
use databend_enterprise_features::vacuum::get_vacuum_handler;
use databend_storages_common_table_meta::meta::BlockHLL;
use databend_storages_common_table_meta::meta::BlockTopN;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SnapshotId;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::TableSnapshotStatistics;
use log::debug;
use log::error;
use log::info;
use opendal::Operator;

use crate::FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE;
use crate::FUSE_OPT_KEY_ENABLE_AUTO_VACUUM;
use crate::FuseTable;
use crate::io::MetaWriter;
use crate::io::TableMetaLocationGenerator;
use crate::operations::AppendGenerator;
use crate::operations::CommitMeta;
use crate::operations::ConflictResolveContext;
use crate::operations::ExponentialBackoff;
use crate::operations::MutationGenerator;
use crate::operations::SnapshotGenerator;
use crate::operations::StoredSnapshotReconciler;
use crate::operations::TruncateGenerator;
use crate::operations::set_backoff;
use crate::operations::set_compaction_num_block_hint;
use crate::statistics::TableStatsGenerator;
use crate::statistics::stamp_table_statistics_with_snapshot_predecessor;

enum State {
    None,
    FillDefault,
    RefreshTable {
        deleted_rows: u64,
    },
    GenerateSnapshot {
        previous: Option<Arc<TableSnapshot>>,
        table_stats_gen: TableStatsGenerator,
        cluster_key_info: Option<ClusterKeyInfo>,
        table_info: TableInfo,
    },
    ReconcileStored {
        logical_delta: (u64, u64),
        snapshot: TableSnapshot,
        table_info: TableInfo,
        table_statistics: Option<TableSnapshotStatistics>,
        lvt_check: Option<TableLvtCheck>,
        reconciler: Box<StoredSnapshotReconciler>,
        need_read: bool,
    },
    TryCommit {
        logical_delta: (u64, u64),
        data: Vec<u8>,
        snapshot: TableSnapshot,
        table_info: TableInfo,
        table_statistics: Option<TableSnapshotStatistics>,
        lvt_check: Option<TableLvtCheck>,
    },
    Abort(ErrorCode),
    Finish,
}

// Gathers all the segments and commits to the meta server.
pub struct CommitSink<F: SnapshotGenerator> {
    state: State,

    input: Arc<InputPort>,

    ctx: Arc<dyn TableContext>,
    dal: Operator,
    location_gen: TableMetaLocationGenerator,

    table: Arc<dyn Table>,
    copied_files: Option<UpsertTableCopiedFileReq>,
    snapshot_gen: F,
    purge_mode: Option<PurgeMode>,
    retries: u64,
    max_retry_elapsed: Option<Duration>,
    backoff: ExponentialBackoff,

    new_segment_locs: Vec<Location>,
    start_time: Instant,
    prev_snapshot_id: Option<SnapshotId>,
    statistics_hll: BlockHLL,
    insert_top_n: BlockTopN,
    statistics_rows: u64,
    logical_written_bytes: Option<u64>,
    has_logical_writes: bool,
    enable_auto_analyze: bool,

    change_tracking: bool,
    update_stream_meta: Vec<UpdateStreamMetaReq>,
    table_meta_timestamps: TableMetaTimestamps,
    vacuum_handler: Option<Arc<dyn VacuumHandler>>,
    // Tracks whether the ongoing mutation produced no physical changes.
    // We still need to read the previous snapshot before deciding to skip the commit,
    // because new tables must record their first snapshot even for empty writes.
    pending_noop_commit: bool,
    // Recluster may rewrite disjoint segment sets concurrently. Serialize only the final
    // refresh, sequence validation, and metadata CAS.
    acquire_commit_lock: bool,
    expected_ttl: Option<TtlBinding>,
}

#[derive(Debug)]
enum PurgeMode {
    PurgeAllHistory,
    PurgeAccordingToRetention,
}

impl<F> CommitSink<F>
where F: SnapshotGenerator + Send + Sync + 'static
{
    #[allow(clippy::too_many_arguments)]
    pub fn try_create(
        table: &FuseTable,
        ctx: Arc<dyn TableContext>,
        copied_files: Option<UpsertTableCopiedFileReq>,
        update_stream_meta: Vec<UpdateStreamMetaReq>,
        snapshot_gen: F,
        input: Arc<InputPort>,
        max_retry_elapsed: Option<Duration>,
        prev_snapshot_id: Option<SnapshotId>,
        table_meta_timestamps: TableMetaTimestamps,
        acquire_commit_lock: bool,
        expected_ttl: Option<String>,
    ) -> Result<ProcessorPtr> {
        let purge_mode = Self::purge_mode(ctx.as_ref(), table, &snapshot_gen)?;
        let enable_auto_analyze = Self::enable_auto_analyze(ctx.clone(), table, &snapshot_gen);
        let vacuum_handler = if LicenseManagerSwitch::instance()
            .check_enterprise_enabled(ctx.get_license_key(), Vacuum)
            .is_ok()
        {
            Some(get_vacuum_handler())
        } else {
            None
        };

        Ok(ProcessorPtr::create(Box::new(CommitSink {
            state: State::None,
            ctx,
            dal: table.get_operator(),
            location_gen: table.meta_location_generator.clone(),
            table: Arc::new(table.clone()),
            copied_files,
            snapshot_gen,
            purge_mode,
            backoff: ExponentialBackoff::default(),
            retries: 0,
            max_retry_elapsed,
            input,
            new_segment_locs: vec![],
            statistics_hll: HashMap::new(),
            insert_top_n: HashMap::new(),
            statistics_rows: 0,
            logical_written_bytes: None,
            has_logical_writes: false,
            start_time: Instant::now(),
            enable_auto_analyze,
            prev_snapshot_id,
            change_tracking: table.change_tracking_enabled(),
            update_stream_meta,
            table_meta_timestamps,
            vacuum_handler,
            pending_noop_commit: false,
            acquire_commit_lock,
            expected_ttl: expected_ttl.map(|ttl| TtlBinding::new(table.get_table_info(), ttl)),
        })))
    }

    fn purge_mode(
        ctx: &dyn TableContext,
        table: &FuseTable,
        snapshot_gen: &F,
    ) -> Result<Option<PurgeMode>> {
        let mode = if Self::need_to_purge_all_history(table, snapshot_gen) {
            Some(PurgeMode::PurgeAllHistory)
        } else if snapshot_gen.skip_auto_vacuum() {
            None
        } else if is_auto_vacuum_enabled(ctx, table)? {
            Some(PurgeMode::PurgeAccordingToRetention)
        } else {
            None
        };
        Ok(mode)
    }

    fn enable_auto_analyze(
        ctx: Arc<dyn TableContext>,
        table: &FuseTable,
        snapshot_gen: &F,
    ) -> bool {
        if !ctx
            .get_settings()
            .get_enable_auto_analyze()
            .unwrap_or_default()
        {
            return false;
        }

        let enable_auto_analyze = table.get_option(FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE, 0u32);
        if enable_auto_analyze == 0 {
            return false;
        }

        // COMPACT and RECLUSTER never trigger auto analyze, even when they delete expired rows:
        // those rows count toward the drift the next UPDATE, DELETE, MERGE or REPLACE checks.
        snapshot_gen
            .as_any()
            .downcast_ref::<MutationGenerator>()
            .is_some_and(|generator| {
                matches!(
                    generator.mutation_kind,
                    MutationKind::Update
                        | MutationKind::Delete
                        | MutationKind::MergeInto
                        | MutationKind::Replace
                )
            })
    }

    fn is_error_recoverable(&self, e: &ErrorCode) -> bool {
        let code = e.code();
        // When prev_snapshot_id is some, means it is an alter table column modification or truncate.
        if self.prev_snapshot_id.is_some() && code == ErrorCode::TABLE_VERSION_MISMATCHED {
            // In this case if commit to meta fail and error is TABLE_VERSION_MISMATCHED operation will be aborted.
            return false;
        }

        code == ErrorCode::TABLE_VERSION_MISMATCHED
            || (self.purge_mode.is_some() && code == ErrorCode::STORAGE_NOT_FOUND)
    }

    fn no_side_effects_in_meta_store(e: &ErrorCode) -> bool {
        matches!(
            e.code(),
            ErrorCode::TABLE_VERSION_MISMATCHED | ErrorCode::TABLE_SNAPSHOT_EXPIRED
        )
    }

    fn read_meta(&mut self) -> Result<Event> {
        self.start_time = Instant::now();
        {
            self.ctx.set_status_info("begin commit");
        }

        let block = self.input.pull_data().unwrap()?;
        self.input.finish();

        let CommitMeta {
            conflict_resolve_context,
            new_segment_locs,
            logical_updated_rows,
            logical_deleted_rows,
            logical_written_bytes,
            hll,
            top_n,
            ..
        } = CommitMeta::try_from(block)?;
        self.logical_written_bytes = logical_written_bytes;

        let has_new_segments = !new_segment_locs.is_empty();
        let statistics_rows = conflict_resolve_context.logical_insert_rows(logical_deleted_rows)
            + logical_updated_rows;
        let has_hll = statistics_rows > 0 && !hll.is_empty();
        let has_top_n = !top_n.is_empty();
        let is_append_only_txn = self.is_append_only_txn();
        self.has_logical_writes = statistics_rows > 0
            && (is_append_only_txn
                || self
                    .snapshot_gen
                    .as_any()
                    .downcast_ref::<MutationGenerator>()
                    .is_some_and(|generator| {
                        matches!(
                            generator.mutation_kind,
                            MutationKind::Insert
                                | MutationKind::Update
                                | MutationKind::MergeInto
                                | MutationKind::Replace
                        )
                    }));
        let should_preserve_statistics_rows =
            has_hll || has_top_n || (has_new_segments && is_append_only_txn);

        self.new_segment_locs = new_segment_locs;

        if should_preserve_statistics_rows {
            self.statistics_rows = statistics_rows;
            self.statistics_hll = hll;
            self.insert_top_n = top_n;
        }

        self.backoff = set_backoff(None, None, self.max_retry_elapsed);

        // Decide whether this mutation ended up as a no-op. We postpone the actual
        // "skip commit" decision until `State::FillDefault`, after we know whether
        // the table already has a snapshot.
        self.pending_noop_commit = Self::should_skip_commit(
            &conflict_resolve_context,
            has_new_segments,
            has_hll,
            has_top_n,
            self.allow_append_only_skip(),
        );

        self.snapshot_gen
            .set_conflict_resolve_context(conflict_resolve_context);
        self.snapshot_gen
            .set_logical_change_delta(logical_updated_rows, logical_deleted_rows);

        self.state = State::FillDefault;

        Ok(Event::Async)
    }

    fn need_to_purge_all_history(table: &FuseTable, snapshot_gen: &F) -> bool {
        if table.is_transient() {
            return true;
        }

        snapshot_gen
            .as_any()
            .downcast_ref::<TruncateGenerator>()
            .is_some_and(|generator| matches!(generator.mode(), TruncateMode::DropAll))
    }

    fn should_skip_commit(
        ctx: &ConflictResolveContext,
        has_new_segments: bool,
        has_new_hll: bool,
        has_new_top_n: bool,
        allow_append_only_skip: bool,
    ) -> bool {
        if has_new_segments || has_new_hll || has_new_top_n {
            return false;
        }

        match ctx {
            ConflictResolveContext::ModifiedSegmentExistsInLatest(changes) => {
                changes.appended_segments.is_empty()
                    && changes.replaced_segments.is_empty()
                    && changes.removed_segment_indexes.is_empty()
            }
            ConflictResolveContext::RefreshSegments(changes) => changes.is_empty(),
            ConflictResolveContext::AppendOnly((merged, _)) => {
                allow_append_only_skip && merged.merged_segments.is_empty()
            }
            _ => false,
        }
    }

    fn need_truncate(&self) -> bool {
        self.snapshot_gen
            .as_any()
            .downcast_ref::<TruncateGenerator>()
            .is_some_and(|generator| !matches!(generator.mode(), TruncateMode::Delete))
    }

    fn is_append_only_txn(&self) -> bool {
        self.snapshot_gen
            .as_any()
            .downcast_ref::<AppendGenerator>()
            .is_some()
    }

    fn has_insert_top_n_input(&self) -> bool {
        // Transaction commits may collapse intermediate snapshot lineage, so keep append TopN
        // refresh to autocommit inserts until transaction stats invalidation is defined.
        self.snapshot_gen
            .as_any()
            .downcast_ref::<AppendGenerator>()
            .is_some_and(|g| !g.is_overwrite())
            && !self.ctx.txn_mgr().lock().is_active()
    }

    /// Append-only inserts (e.g. `INSERT INTO t SELECT ...`) may skip committing if nothing was
    /// written. `INSERT OVERWRITE ...` still need a snapshot even when nothing was written, so we
    /// disable skipping when `AppendGenerator` is in overwrite mode.
    fn allow_append_only_skip(&self) -> bool {
        self.snapshot_gen
            .as_any()
            .downcast_ref::<AppendGenerator>()
            .is_some_and(|g| !g.is_overwrite())
    }

    async fn clean_history(&self, purge_mode: &PurgeMode) -> Result<()> {
        {
            let table_info = self.table.get_table_info();
            info!(
                "cleaning historical data. table: {}, ident: {}, purge_mode {:?}",
                table_info.desc, table_info.ident, purge_mode
            );
        }

        let latest = self.table.refresh(self.ctx.as_ref()).await?;
        let tbl = FuseTable::try_from_table(latest.as_ref())?;

        if let Some(vacuum_handler) = &self.vacuum_handler {
            let respect_flash_back = true;
            tbl.vacuum_table(
                self.ctx.clone(),
                vacuum_handler.as_ref(),
                respect_flash_back,
            )
            .await;
        } else {
            info!("No vacuum handler available for auto vacuuming, please verify your license");
        }

        Ok(())
    }

    /// Commits pending stream meta updates without creating a new snapshot for the target table.
    ///
    /// Used when the mutation produced no table changes but still consumed streams. The update
    /// goes through the catalog, so it is buffered in an active explicit transaction and follows
    /// the transaction's commit / rollback semantics, or is committed directly in autocommit mode.
    async fn commit_stream_meta_only(&self) -> Result<()> {
        if self.update_stream_meta.is_empty() {
            return Ok(());
        }

        let table_info = self.table.get_table_info();
        let catalog = self.ctx.get_catalog(table_info.catalog()).await?;
        catalog
            .update_multi_table_meta(&self.ctx.get_tenant(), UpdateMultiTableMetaReq {
                update_stream_metas: self.update_stream_meta.clone(),
                ..Default::default()
            })
            .await?;

        let stream_descriptions = self
            .update_stream_meta
            .iter()
            .map(|s| (s.stream_id, s.seq))
            .collect::<Vec<_>>();
        info!(
            "No table changes detected for table {} ({}), stream metas committed: {:?}",
            table_info.desc, table_info.ident, stream_descriptions
        );
        Ok(())
    }
}

#[async_trait::async_trait]
impl<F> Processor for CommitSink<F>
where F: SnapshotGenerator + Send + Sync + 'static
{
    fn name(&self) -> String {
        "CommitSink".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if matches!(
            &self.state,
            State::GenerateSnapshot { .. }
                | State::ReconcileStored {
                    need_read: false,
                    ..
                }
                | State::Abort(_)
        ) {
            return Ok(Event::Sync);
        }

        if matches!(
            &self.state,
            State::FillDefault
                | State::ReconcileStored {
                    need_read: true,
                    ..
                }
                | State::TryCommit { .. }
                | State::RefreshTable { .. }
        ) {
            return Ok(Event::Async);
        }

        if matches!(self.state, State::Finish) {
            return Ok(Event::Finished);
        }

        if self.input.is_finished() {
            return Ok(Event::Finished);
        }

        if !self.input.has_data() {
            self.input.set_need_data();
            return Ok(Event::NeedData);
        }

        self.read_meta()
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::None) {
            State::GenerateSnapshot {
                previous,
                mut table_stats_gen,
                cluster_key_info,
                table_info,
            } => {
                let change_tracking_enabled_during_commit = {
                    let no_change_tracking_at_beginning = !self.change_tracking;
                    // note that `self.table` might be refreshed if commit retried
                    let change_tracking_enabled_now = self.table.change_tracking_enabled();

                    no_change_tracking_at_beginning && change_tracking_enabled_now
                };

                if !self.is_append_only_txn() && change_tracking_enabled_during_commit {
                    // If change tracking is not enabled when the txn start, but is enabled when committing,
                    // then the txn should be aborted.
                    // For mutations other than append-only, stream column values (like _origin_block_id)
                    // must be properly generated. If not, CDC will not function as expected.
                    self.state = State::Abort(ErrorCode::StorageOther(
                        "commit failed because change tracking was enabled during the commit process",
                    ));
                    return Ok(());
                }

                // now:
                // - either current txn IS append-only
                //    even if this is a conflict txn T (in the meaning of table version) has been
                // committed, which has changed the change-tracking state from disabled to enabled,
                // merging with transaction T is still safe, since the CDC mechanism allows it.
                // - or change-tracking state is NOT changed.
                //    in this case, we only need standard conflict resolution.
                // therefore, we can safely proceed.

                if self.snapshot_gen.is_noop_against(&previous) {
                    info!(
                        event = "commit.refresh_noop",
                        table_id = table_info.ident.table_id,
                        retries = self.retries;
                        "All refreshed segments were concurrently superseded; skipping commit"
                    );
                    self.ctx.set_status_info(
                        "All refreshed segments were concurrently superseded, skip commit",
                    );
                    self.state = State::Finish;
                    return Ok(());
                }

                let mut table_statistics = table_stats_gen.take_table_statistics();
                let logical_delta = self.snapshot_gen.logical_change_delta(&previous);
                match self.snapshot_gen.generate_new_snapshot(
                    &table_info,
                    cluster_key_info,
                    previous,
                    self.ctx.txn_mgr(),
                    self.table_meta_timestamps,
                    table_stats_gen,
                ) {
                    Ok(snapshot) => {
                        let lvt_check =
                            FuseTable::build_table_lvt_check(&table_info, snapshot.timestamp)?;
                        stamp_table_statistics_with_snapshot_predecessor(
                            &mut table_statistics,
                            &snapshot,
                        );
                        let reconciler = if self
                            .snapshot_gen
                            .as_any()
                            .downcast_ref::<MutationGenerator>()
                            .is_some_and(|g| {
                                !matches!(
                                    g.mutation_kind,
                                    MutationKind::Insert | MutationKind::Replace
                                )
                            }) {
                            StoredSnapshotReconciler::try_new(
                                self.ctx.clone(),
                                &self.dal,
                                &snapshot,
                            )?
                        } else {
                            None
                        };
                        if let Some(reconciler) = reconciler {
                            self.state = State::ReconcileStored {
                                logical_delta,
                                snapshot,
                                table_info,
                                table_statistics,
                                lvt_check,
                                reconciler: Box::new(reconciler),
                                need_read: true,
                            };
                        } else {
                            self.state = State::TryCommit {
                                logical_delta,
                                data: snapshot.to_bytes()?,
                                snapshot,
                                table_info,
                                table_statistics,
                                lvt_check,
                            };
                        }
                    }
                    Err(e) => {
                        self.state = State::Abort(e);
                    }
                }
            }
            State::ReconcileStored {
                logical_delta,
                snapshot,
                table_info,
                table_statistics,
                lvt_check,
                mut reconciler,
                ..
            } => {
                if reconciler.process_chunk(&snapshot)? {
                    let snapshot = reconciler.into_reconciled(snapshot);
                    self.state = State::TryCommit {
                        logical_delta,
                        data: snapshot.to_bytes()?,
                        snapshot,
                        table_info,
                        table_statistics,
                        lvt_check,
                    };
                } else {
                    self.state = State::ReconcileStored {
                        logical_delta,
                        snapshot,
                        table_info,
                        table_statistics,
                        lvt_check,
                        reconciler,
                        need_read: true,
                    };
                }
            }
            State::Abort(e) => {
                let duration = self.start_time.elapsed();
                metrics_inc_commit_aborts();
                metrics_inc_commit_milliseconds(duration.as_millis());
                error!(
                    "transaction aborted after {} retries, which took {} ms, cause: {:?}",
                    self.retries,
                    duration.as_millis(),
                    e
                );
                return Err(e);
            }
            _ => return Err(ErrorCode::Internal("It's a bug.")),
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::None) {
            State::FillDefault => {
                let fuse_table = FuseTable::try_from_table(self.table.as_ref())?.to_owned();
                let previous = fuse_table
                    .read_table_snapshot_with_policy(self.ctx.cache_policy())
                    .await
                    .map_err(|e| {
                    if e.code() == ErrorCode::STORAGE_NOT_FOUND {
                        e.add_message(
                            "Previous table snapshot not found. This could indicate the table is currently being vacuumed. Please check the settings for `data_retention_time_in_days` and the table option `data_retention_period_in_hours` to ensure they are not set too low.",
                        )
                    } else {
                        e
                    }
                })?;

                let require_initial_snapshot = self.table.is_temp();
                // Only skip when both conditions hold:
                // 1) the mutation touched nothing (`pending_noop_commit` is true).
                // 2) the table already has a snapshot, or it's safe to skip the initial snapshot.
                //    CTAS-created temporary tables must still commit even when the SELECT returns zero rows,
                //    because `system.temporary_tables` currently depends on the committed table meta to show
                //    correct statistics.
                let skip_commit =
                    self.pending_noop_commit && (previous.is_some() || !require_initial_snapshot);
                // Reset the flag so subsequent mutations (or retries) re-evaluate their own no-op status.
                self.pending_noop_commit = false;
                if skip_commit {
                    // The target table is unchanged, but consumed streams must still advance.
                    // Otherwise the stream keeps pointing at an old snapshot, which may later be
                    // purged and make the stream unreadable.
                    self.commit_stream_meta_only().await?;
                    self.ctx
                        .set_status_info("No table changes detected, skip commit");
                    self.state = State::Finish;
                    return Ok(());
                }

                // save current table info when commit to meta server
                // if table_id not match, update table meta will fail
                let table_info = if fuse_table.table_info.meta.virtual_schema.is_some() {
                    let mut table_info = fuse_table.table_info.clone();
                    // The virtual schema in table meta has been deprecated
                    table_info.meta.virtual_schema = None;
                    table_info
                } else {
                    fuse_table.table_info.clone()
                };

                // check if snapshot has been changed
                let snapshot_has_changed = self.prev_snapshot_id.is_some_and(|prev_snapshot_id| {
                    previous
                        .as_ref()
                        .is_none_or(|previous| previous.snapshot_id != prev_snapshot_id)
                });
                if snapshot_has_changed {
                    // if snapshot has changed abort operation
                    self.state = State::Abort(ErrorCode::StorageOther(
                        "commit failed because the snapshot had changed during the commit process",
                    ));
                } else {
                    let table_stats_gen = fuse_table
                        .generate_table_stats(
                            &previous,
                            &self.statistics_hll,
                            self.statistics_rows,
                            &self.insert_top_n,
                            self.has_insert_top_n_input(),
                            self.table_meta_timestamps.segment_block_timestamp,
                            self.ctx.cache_policy(),
                        )
                        .await?;
                    self.state = State::GenerateSnapshot {
                        previous,
                        table_stats_gen,
                        cluster_key_info: fuse_table.cluster_key_info(),
                        table_info,
                    };
                }
            }
            State::ReconcileStored {
                logical_delta,
                snapshot,
                table_info,
                table_statistics,
                lvt_check,
                mut reconciler,
                ..
            } => {
                reconciler.read_next_chunk(&snapshot).await?;
                self.state = State::ReconcileStored {
                    logical_delta,
                    snapshot,
                    table_info,
                    table_statistics,
                    lvt_check,
                    reconciler,
                    need_read: false,
                };
            }
            State::TryCommit {
                logical_delta,
                data,
                snapshot,
                table_info,
                table_statistics,
                lvt_check,
            } => {
                snapshot.ensure_segments_unique()?;
                let location = self
                    .location_gen
                    .gen_snapshot_location(&snapshot.snapshot_id, snapshot.format_version)?;
                self.dal.write(&location, data).await?;
                let table_statistics_location = snapshot.table_statistics_location();
                if let (Some(table_statistics), Some(table_statistics_location)) =
                    (&table_statistics, &table_statistics_location)
                {
                    table_statistics
                        .write_meta(&self.dal, table_statistics_location)
                        .await?;
                }
                let imperfect_count =
                    snapshot.summary.block_count - snapshot.summary.perfect_block_count;

                // enable auto analyze.
                let mut enable_auto_analyze = false;
                if self.enable_auto_analyze {
                    if let Some(meta) = &snapshot.summary.additional_stats_meta {
                        let actual_rows =
                            snapshot.summary.row_count.saturating_sub(meta.unstats_rows);
                        let stats_rows = meta.row_count;
                        let diff = stats_rows.abs_diff(actual_rows);
                        enable_auto_analyze = diff * 10 >= actual_rows;
                    }
                }

                let catalog = self.ctx.get_catalog(table_info.catalog()).await?;
                let commit_guard = if self.acquire_commit_lock {
                    // Fixed-snapshot maintenance must replan after a foreground
                    // commit, so don't hold a worker slot waiting behind its lock.
                    let lock_opt = if self.prev_snapshot_id.is_some() {
                        LockTableOption::LockNoRetry
                    } else {
                        LockTableOption::LockWithRetry
                    };
                    let wait_start = Instant::now();
                    let guard = self
                        .ctx
                        .clone()
                        .acquire_table_lock_by_id(
                            table_info.catalog(),
                            table_info.ident.table_id,
                            &lock_opt,
                        )
                        .await?;
                    metrics_observe_maintenance_commit_gate_wait_milliseconds(
                        wait_start.elapsed().as_millis() as u64,
                    );
                    guard
                } else {
                    None
                };

                // Protect the metadata RPC and successful-publication bookkeeping from
                // cooperative maintenance cancellation. The caller may still force an
                // unknown outcome after its bounded cleanup grace; never delete on that
                // assumption. Foreground/temporary-table behavior is unchanged.
                let mut publication_guard = self.ctx.begin_maintenance_publication()?;
                let commit_result = async {
                    if self.acquire_commit_lock {
                        self.table = self.table.refresh(self.ctx.as_ref()).await?;
                        let latest_info = self.table.get_table_info();
                        if latest_info.meta.drop_on.is_some() {
                            return Err(ErrorCode::InvalidOperation(format!(
                                "table {} was dropped before maintenance commit",
                                latest_info.ident.table_id
                            )));
                        }
                        if latest_info.ident.table_id != table_info.ident.table_id
                            || latest_info.ident.seq != table_info.ident.seq
                        {
                            return Err(ErrorCode::TableVersionMismatched(format!(
                                "table changed before maintenance commit: expected {}, actual {}",
                                table_info.ident, latest_info.ident
                            )));
                        }
                    }

                    FuseTable::try_from_table(self.table.as_ref())?
                        .update_table_meta(
                            self.ctx.as_ref(),
                            catalog.clone(),
                            &table_info,
                            &self.location_gen,
                            snapshot,
                            location,
                            &self.copied_files,
                            &self.update_stream_meta,
                            &self.dal,
                            lvt_check,
                        )
                        .await
                }
                .await;
                // Do not hold the commit gate during vacuum, retry backoff, or snapshot rebase.
                drop(commit_guard);
                if commit_result.is_err() {
                    // No retry/backoff is part of the publication critical section.
                    drop(publication_guard.take());
                    if self.ctx.is_automatic_maintenance() {
                        self.ctx
                            .check_aborting()
                            .map_err(|cause| cause.with_context("after maintenance publication"))?;
                    }
                }

                let (_, deleted_rows) = logical_delta;
                match commit_result {
                    Ok(_) => {
                        // The deletion is committed even if post-commit cleanup fails.
                        if let Some(ttl) = &self.expected_ttl
                            && deleted_rows > 0
                        {
                            let kind = self
                                .snapshot_gen
                                .as_any()
                                .downcast_ref::<MutationGenerator>()
                                .map(|generator| generator.mutation_kind);
                            let operation = match kind {
                                Some(MutationKind::Compact) => "compact",
                                Some(MutationKind::Recluster) => "recluster",
                                // MATERIALIZE TTL runs as a DELETE.
                                _ => "materialize_ttl",
                            };
                            metrics_inc_ttl_deleted_rows(operation, deleted_rows);
                            info!(
                                event = "mutation.ttl_deleted",
                                operation,
                                table_id = table_info.ident.table_id,
                                deleted_rows,
                                ttl = ttl.definition.as_str();
                                "Mutation deleted rows expired by TTL"
                            );
                        }
                        if self.has_logical_writes
                            && let Some(cluster_key_id) = table_info.meta.cluster_key_id()
                        {
                            self.ctx.record_recluster_write(
                                table_info.ident.table_id,
                                cluster_key_id,
                                self.logical_written_bytes,
                            );
                        }
                        // Only ASYNC indexes leave work for the post-write Refresh.
                        if table_info
                            .meta
                            .indexes
                            .values()
                            .any(|index| !index.sync_creation)
                        {
                            for segment_loc in std::mem::take(&mut self.new_segment_locs) {
                                self.ctx.written_segment_locations().add(segment_loc);
                            }
                        }
                        self.ctx.txn_mgr().lock().add_table_delta(
                            table_info.ident.table_id,
                            logical_delta,
                            &self.statistics_hll,
                            self.statistics_rows,
                        );
                        set_compaction_num_block_hint(
                            self.ctx.as_ref(),
                            &table_info,
                            imperfect_count,
                        );

                        if self.need_truncate() {
                            // Truncate table operation should be executed in the context of ddl,
                            // which implies auto commit mode.
                            // Note that `catalog.truncate_table` may mutate table state in the meta server.
                            assert!(!self.ctx.txn_mgr().lock().is_active());
                            catalog
                                .truncate_table(&table_info, TruncateTableReq {
                                    table_id: table_info.ident.table_id,
                                    batch_size: None,
                                })
                                .await?;
                        }

                        if let Some(purge_mode) = &self.purge_mode {
                            // Flag to determine whether to vacuum data immediately or defer it
                            let mut purge_immediately = true;
                            {
                                let txn_mgr_ref = self.ctx.txn_mgr();
                                let mut txn_mgr = txn_mgr_ref.lock();
                                if txn_mgr.is_active() {
                                    // If inside an active transaction, schedule the table for purging after
                                    // the transaction completes
                                    txn_mgr.defer_table_purge(table_info);
                                    purge_immediately = false;
                                }
                            }
                            if purge_immediately {
                                // No inside an active transaction, safe to vacuum data immediately
                                self.clean_history(purge_mode).await?;
                            }
                        }

                        metrics_inc_commit_mutation_success();
                        {
                            let elapsed_time = self.start_time.elapsed();
                            let status = format!(
                                "Mutation committed successfully after {} retries in {:?}",
                                self.retries, elapsed_time
                            );
                            metrics_inc_commit_milliseconds(elapsed_time.as_millis());
                            self.ctx.set_status_info(&status);
                        }
                        if let Some(files) = &self.copied_files {
                            metrics_inc_commit_copied_files(files.file_info.len() as u64);
                        }
                        if enable_auto_analyze {
                            self.ctx.set_enable_auto_analyze(true);
                        }
                        let target_descriptions = {
                            let table_info = self.table.get_table_info();
                            let tbl = (&table_info.name, table_info.ident, &table_info.meta.engine);

                            let stream_descriptions = self
                                .update_stream_meta
                                .iter()
                                .map(|s| (s.stream_id, s.seq, "stream"))
                                .collect::<Vec<_>>();
                            (tbl, stream_descriptions)
                        };
                        info!(
                            logical_written_bytes :? = self.logical_written_bytes;
                            "Mutation committed successfully, targets: {:?}",
                            target_descriptions
                        );
                        self.state = State::Finish;
                    }
                    Err(e) if self.is_error_recoverable(&e) => {
                        if self.acquire_commit_lock {
                            metrics_inc_maintenance_occ_retries();
                        }
                        let table_info = self.table.get_table_info();
                        match self.backoff.next_backoff() {
                            Some(d) => {
                                let name = table_info.name.clone();
                                debug!(
                                    "TableVersionMismatched error detected, transaction will retry in {} ms. Table: {}, ID: {}",
                                    d.as_millis(),
                                    name.as_str(),
                                    table_info.ident
                                );
                                tokio::time::sleep(d).await;
                                self.retries += 1;
                                self.state = State::RefreshTable { deleted_rows };
                            }
                            None => {
                                // Commit not fulfilled. try to abort the operations.
                                // if it is safe to do so.
                                if Self::no_side_effects_in_meta_store(&e) {
                                    // if we are sure that table state inside metastore has not been
                                    // modified by this operation, abort this operation.
                                    self.state = State::Abort(e);
                                } else {
                                    return Err(ErrorCode::OCCRetryFailure(format!(
                                        "can not fulfill the tx after retries({} times, {} ms), aborted. table name {}, identity {}",
                                        self.retries,
                                        Instant::now()
                                            .duration_since(self.backoff.start_time)
                                            .as_millis(),
                                        table_info.name.as_str(),
                                        table_info.ident,
                                    )));
                                }
                            }
                        }
                    }
                    Err(e) => {
                        if Self::no_side_effects_in_meta_store(&e) {
                            // Meta rejected the transaction before applying any writes. Enter the
                            // normal abort state for consistent accounting, but do not retry: the
                            // already-written objects retain their timestamps.
                            self.state = State::Abort(e);
                        } else {
                            // The metastore outcome may be ambiguous; propagate without treating
                            // the operation as a confirmed abort.
                            return Err(e);
                        }
                    }
                };
            }
            State::RefreshTable { deleted_rows } => {
                self.table = self.table.refresh(self.ctx.as_ref()).await?;
                if let Some(expected) = &self.expected_ttl
                    && deleted_rows > 0
                {
                    expected.validate(self.table.get_table_info())?;
                }
                self.snapshot_gen
                    .validate_commit(self.table.get_table_info())?;
                let fuse_table = FuseTable::try_from_table(self.table.as_ref())?.to_owned();
                let previous = fuse_table
                    .read_table_snapshot_with_policy(self.ctx.cache_policy())
                    .await?;
                let table_stats_gen = fuse_table
                    .generate_table_stats(
                        &previous,
                        &self.statistics_hll,
                        self.statistics_rows,
                        &self.insert_top_n,
                        self.has_insert_top_n_input(),
                        self.table_meta_timestamps.segment_block_timestamp,
                        self.ctx.cache_policy(),
                    )
                    .await?;

                // save current table info when commit to meta server
                // if table_id not match, update table meta will fail
                let table_info = if fuse_table.table_info.meta.virtual_schema.is_some() {
                    let mut table_info = fuse_table.table_info.clone();
                    // The virtual schema in table meta has been deprecated
                    table_info.meta.virtual_schema = None;
                    table_info
                } else {
                    fuse_table.table_info.clone()
                };
                self.state = State::GenerateSnapshot {
                    previous,
                    table_stats_gen,
                    cluster_key_info: fuse_table.cluster_key_info(),
                    table_info,
                };
            }
            _ => return Err(ErrorCode::Internal("It's a bug.")),
        }
        Ok(())
    }
}

pub fn is_auto_vacuum_enabled(ctx: &dyn TableContext, table: &FuseTable) -> Result<bool> {
    // Priority for auto vacuum:
    // - If table-level option `FUSE_OPT_KEY_ENABLE_AUTO_VACUUM` is set, it takes precedence.
    // - If table-level option is not set, fall back to the setting.
    match table
        .table_info
        .options()
        .get(FUSE_OPT_KEY_ENABLE_AUTO_VACUUM)
    {
        Some(value) => Ok(value.parse::<u32>()? != 0),
        None => ctx.get_settings().get_enable_auto_vacuum(),
    }
}
