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

databend_common_tracing::register_module_tag!("[FUSE-RECLUSTER]");

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

use databend_common_base::base::ProgressValues;
use databend_common_catalog::plan::BlockMetaOptions;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::ReclusterInfoSideCar;
use databend_common_catalog::plan::ReclusterParts;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContextCachePolicy;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRefExt;
use databend_common_functions::local_fn;
use databend_common_license::license::Feature::Vacuum;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_metrics::storage::metrics_inc_segment_claim_conflicts;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::always_callback;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::TypeChecker;
use databend_common_sql::bind_table;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::ReclusterPlan;
use databend_common_storages_fuse::FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::DistributedRangeReclusterPlan;
use databend_common_storages_fuse::operations::ReclusterFinalCarry;
use databend_common_storages_fuse::operations::ReclusterMode;
use databend_common_storages_fuse::operations::VectorFinalPlan;
use databend_common_storages_fuse::operations::VectorReclusterBlock;
use databend_common_storages_fuse::operations::is_auto_vacuum_enabled;
use databend_common_storages_fuse::operations::vector_final_plan;
use databend_common_storages_fuse::segment_zone_map::RefreshOutcome;
use databend_enterprise_vacuum_handler::get_vacuum_handler;
use databend_storages_common_table_meta::meta::TableSnapshot;
use log::error;
use log::info;
use log::warn;
use rand::Rng;

use crate::clusters::ClusterHelper;
use crate::interpreters::Interpreter;
use crate::interpreters::InterpreterClusteringHistory;
use crate::interpreters::common::check_expected_table_id;
use crate::interpreters::common::check_maintenance_target;
use crate::interpreters::hook::vacuum_hook::hook_clear_m_cte_temp_table;
use crate::interpreters::hook::vacuum_hook::hook_disk_temp_dir;
use crate::interpreters::hook::vacuum_hook::hook_vacuum_temp_files;
use crate::locks::CoordinationManager;
use crate::physical_plans::CommitSink;
use crate::physical_plans::CommitType;
use crate::physical_plans::Exchange;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanMeta;
use crate::physical_plans::RECLUSTER_RANGE_BUCKET_OVERFLOW;
use crate::physical_plans::Recluster;
use crate::physical_plans::ReclusterRangeSink;
use crate::physical_plans::ReclusterRangeSource;
use crate::pipelines::PipelineBuildResult;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelineCompleteExecutor;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;
use crate::sessions::TableContextTelemetry;

const MAX_SEGMENT_CLAIM_RETRIES: usize = 3;
/// Committed FINAL rounds between two segment zone map refreshes; the rounds
/// after the last refresh are covered once the statement ends.
const ZONE_MAP_REFRESH_ROUNDS: usize = 10;
/// Live status update cadence while a recluster round pipeline is executing.
const RECLUSTER_PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq, Eq)]
enum ReclusterRoundOutcome {
    Committed,
    NoParts,
    ClaimRetriesExhausted,
}

enum ReclusterCandidate {
    Linear(ReclusterParts),
    DistributedRange(Box<DistributedRangeReclusterPlan>),
}

impl ReclusterRoundOutcome {
    fn stop_reason(&self) -> Option<&'static str> {
        match self {
            Self::Committed => None,
            Self::NoParts => Some("no_recluster_parts"),
            Self::ClaimRetriesExhausted => Some("claim_retries_exhausted"),
        }
    }
}

pub struct ReclusterTableInterpreter {
    ctx: Arc<QueryContext>,
    plan: ReclusterPlan,
    allow_segment_claims: bool,
}

impl ReclusterTableInterpreter {
    pub fn try_create(
        ctx: Arc<QueryContext>,
        plan: ReclusterPlan,
        allow_segment_claims: bool,
    ) -> Result<Self> {
        Ok(Self {
            ctx,
            plan,
            allow_segment_claims,
        })
    }
}

#[async_trait::async_trait]
impl Interpreter for ReclusterTableInterpreter {
    fn name(&self) -> &str {
        "ReclusterTableInterpreter"
    }

    fn is_maintenance(&self) -> bool {
        true
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            let ctx = self.ctx.clone();
            let recluster_timeout_secs = ctx.get_settings().get_recluster_timeout_secs()?;

            let mut rounds = 0;
            let mut push_downs = None;
            // FINAL carry is scoped to this fixed-scan statement loop.
            // A new FINAL statement starts from the table head again.
            let mut linear_final_carry = ReclusterFinalCarry::default();
            let start = SystemTime::now();
            let timeout = Duration::from_secs(recluster_timeout_secs);
            let is_final = self.plan.is_final;
            // Vector FINAL: what it does is decided from the blocks when it starts (see
            // `vector_final_plan`); the full pass starts at once. This scans every block
            // meta, so it is skipped when FINAL rewrites part of the table at most:
            // `LIMIT 0` does no work, and a `WHERE` selection only rewrites the selected
            // segments, which the scan would not tell apart. These recluster the level-0
            // blocks by rounds, as a recluster without FINAL does.
            let vector_plan =
                if is_final && self.plan.limit != Some(0) && self.plan.selection.is_none() {
                    match self.vector_recluster_blocks().await {
                        Ok(Some(blocks)) => {
                            let plan = vector_final_plan(&blocks);
                            if plan == VectorFinalPlan::FullPass {
                                let blocks: HashSet<String> =
                                    blocks.into_iter().map(|block| block.location).collect();
                                info!(
                                    event = "recluster.vector_full_pass",
                                    blocks = blocks.len();
                                    "Recluster starts the vector full pass"
                                );
                                linear_final_carry.start_vector_full_pass(blocks);
                            }
                            plan
                        }
                        Ok(None) => VectorFinalPlan::Rounds,
                        Err(e) => return Err(e.with_context("failed to execute")),
                    }
                } else {
                    VectorFinalPlan::Rounds
                };
            let mut committed_rounds = 0;
            let mut zone_map_rounds = 0;
            let mut progress = ReclusterProgress::new(
                is_final && self.plan.selection.is_none() && self.plan.limit.is_none(),
            );
            let (result, stop_reason) = loop {
                if let Err(err) = ctx.check_aborting() {
                    error!(
                        event = "recluster.aborted",
                        rounds;
                        "Recluster aborted before next round"
                    );
                    break (Err(err.with_context("failed to execute")), "aborted");
                }
                if vector_plan == VectorFinalPlan::Skip {
                    // Rows not mixed yet are below the full pass threshold, or none:
                    // they keep their level to add up.
                    break (Ok(()), "vector rows not mixed below full pass threshold");
                }

                rounds += 1;
                let res = self
                    .execute_recluster(
                        rounds,
                        &mut push_downs,
                        &mut linear_final_carry,
                        &mut progress,
                    )
                    .await;

                match res {
                    Ok(outcome) => {
                        // The full pass ends when only blocks it wrote remain.
                        if let Some(reason) = outcome.stop_reason() {
                            break (Ok(()), reason);
                        }
                        committed_rounds += 1;
                        ctx.set_status_info(&progress.format_round_done(
                            rounds,
                            committed_rounds,
                            linear_final_carry.scan_cursor(),
                            ctx.get_scan_progress_value().bytes as u64,
                            ctx.get_write_progress_value().bytes as u64,
                        ));
                        // A FINAL recluster may run for a long time, so the segment
                        // zone map is refreshed along the way, not only at the end.
                        if committed_rounds % ZONE_MAP_REFRESH_ROUNDS == 0 {
                            ctx.set_status_info(&progress.format_maintenance(
                                "refresh_zonemap",
                                rounds,
                                committed_rounds,
                                linear_final_carry.scan_cursor(),
                            ));
                            self.refresh_segment_zone_map().await;
                            zone_map_rounds = committed_rounds;
                        }
                    }
                    Err(e) => {
                        if is_final
                            && (matches!(
                                e.code(),
                                ErrorCode::LEASE_EXPIRED
                                    | ErrorCode::TABLE_ALREADY_LOCKED
                                    | ErrorCode::TABLE_VERSION_MISMATCHED
                                    | ErrorCode::UNRESOLVABLE_CONFLICT
                            ) || e.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW))
                        {
                            // Keep FINAL carry across retryable conflicts. FINAL is
                            // a bounded fixed scan and does not restart from table
                            // head to chase concurrent snapshot drift.
                            warn!(
                                event = "recluster.retry",
                                reason = "retryable_conflict",
                                round = rounds,
                                code = e.code(),
                                error :? = e;
                                "Recluster round failed with retryable conflict"
                            );
                        } else {
                            error!(
                                event = "recluster.failed",
                                round = rounds,
                                code = e.code(),
                                error :? = e;
                                "Recluster round failed"
                            );
                            break (Err(e), "error");
                        }
                    }
                }

                let elapsed_time = SystemTime::now().duration_since(start).unwrap_or_default();

                if !is_final {
                    break (Ok(()), "single_round_completed");
                }

                if elapsed_time >= timeout {
                    warn!(
                        event = "recluster.timeout",
                        rounds,
                        timeout_secs = recluster_timeout_secs;
                        "Recluster stopped at time limit"
                    );
                    break (Ok(()), "timeout");
                }
            };

            info!(
                event = "recluster.finished",
                catalog = self.plan.catalog.as_str(),
                database = self.plan.database.as_str(),
                table = self.plan.table.as_str(),
                is_final,
                rounds,
                committed_rounds,
                stop_reason,
                success = result.is_ok(),
                elapsed :? = SystemTime::now().duration_since(start).unwrap_or_default();
                "Recluster finished"
            );

            if committed_rounds > zone_map_rounds {
                ctx.set_status_info(&progress.format_maintenance(
                    "refresh_zonemap",
                    rounds,
                    committed_rounds,
                    linear_final_carry.scan_cursor(),
                ));
                self.refresh_segment_zone_map().await;
            }
            if committed_rounds > 0 {
                ctx.set_status_info(&progress.format_maintenance(
                    "vacuum",
                    rounds,
                    committed_rounds,
                    linear_final_carry.scan_cursor(),
                ));
                self.vacuum_table_history().await;
            }
            if result.is_ok() {
                ctx.set_status_info(&progress.format_done(
                    rounds,
                    committed_rounds,
                    stop_reason,
                    ctx.get_scan_progress_value().bytes as u64,
                    ctx.get_write_progress_value().bytes as u64,
                ));
            }

            result?;
            Ok(PipelineBuildResult::create())
        })
    }
}

impl ReclusterTableInterpreter {
    async fn vector_recluster_blocks(&self) -> Result<Option<Vec<VectorReclusterBlock>>> {
        let ReclusterPlan {
            catalog,
            database,
            table,
            ..
        } = &self.plan;
        self.ctx.evict_table_from_cache(catalog, database, table)?;
        let tbl = self.ctx.get_table(catalog, database, table).await?;
        let Ok(fuse_table) = FuseTable::try_from_table(tbl.as_ref()) else {
            return Ok(None);
        };
        fuse_table.vector_recluster_blocks(self.ctx.clone()).await
    }

    /// Refresh the segment zone map on the snapshot the last round committed,
    /// subject to its start decision. Recluster is the only writer that builds
    /// it; every other commit carries the pointer along. Failures never fail
    /// the recluster.
    async fn refresh_segment_zone_map(&self) {
        let result = async {
            let settings = self.ctx.get_settings();
            if !settings.get_enable_segment_zone_map()? {
                return Ok(RefreshOutcome::Skipped);
            }
            // The round's on-finished hook evicted the table from the cache, so this
            // is the snapshot the round committed.
            self.ctx.clear_table_meta_timestamps_cache();
            let table = self
                .ctx
                .get_table(&self.plan.catalog, &self.plan.database, &self.plan.table)
                .await?;
            let fuse_table = FuseTable::try_from_table(table.as_ref())?;
            let threshold = settings.get_segment_zone_map_full_segment_threshold()?;
            let ctx = self.ctx.clone();
            fuse_table.refresh_segment_zone_map(ctx, threshold).await
        }
        .await;
        match result {
            Ok(RefreshOutcome::Skipped) => {}
            Ok(outcome) => {
                info!("recluster: segment zone map refresh finished: {outcome:?}");
                // The refresh committed a snapshot; the next round must not plan on
                // the cached table and pay a version-mismatch retry at commit.
                let evicted = self.ctx.evict_table_from_cache(
                    &self.plan.catalog,
                    &self.plan.database,
                    &self.plan.table,
                );
                if let Err(e) = evicted {
                    warn!("recluster: failed to evict table from cache: {e}");
                }
            }
            Err(e) => warn!("recluster: segment zone map refresh failed: {e}"),
        }
    }

    async fn vacuum_table_history(&self) {
        if LicenseManagerSwitch::instance()
            .check_enterprise_enabled(self.ctx.get_license_key(), Vacuum)
            .is_err()
        {
            return;
        }

        let result = async {
            // Bypass the query-level cache. Automatic maintenance must verify the original
            // table ID again; user RECLUSTER statements keep their name-bound semantics.
            let table = self
                .ctx
                .get_catalog(&self.plan.catalog)
                .await?
                .get_table(
                    &self.ctx.get_tenant(),
                    &self.plan.database,
                    &self.plan.table,
                )
                .await?;
            check_expected_table_id(table.get_id(), self.plan.expected_table_id)?;
            let fuse_table = FuseTable::try_from_table(table.as_ref())?;
            // Transient tables retain their existing per-commit PurgeAllHistory behavior.
            if fuse_table.is_transient() {
                return Ok::<_, ErrorCode>(());
            }
            if is_auto_vacuum_enabled(self.ctx.as_ref(), fuse_table)? {
                fuse_table
                    .vacuum_table(self.ctx.clone(), &get_vacuum_handler(), true)
                    .await;
            }
            Ok::<_, ErrorCode>(())
        }
        .await;

        if let Err(error) = result {
            warn!("recluster: final table-history vacuum failed: {error}");
        }
    }

    async fn execute_recluster(
        &self,
        round: usize,
        push_downs: &mut Option<PushDownInfo>,
        linear_final_carry: &mut ReclusterFinalCarry,
        progress: &mut ReclusterProgress,
    ) -> Result<ReclusterRoundOutcome> {
        self.ctx.clear_table_meta_timestamps_cache();
        let start = SystemTime::now();
        let settings = self.ctx.get_settings();

        let ReclusterPlan {
            catalog,
            database,
            table,
            limit,
            ..
        } = &self.plan;
        // Callers that already own the lifecycle lock (for example, MV refresh) disable segment
        // claims to avoid reacquiring the shared table lock at the commit gate.
        let use_segment_claims = self.allow_segment_claims && settings.get_enable_table_lock()?;

        // Concurrent planning must evict this cache so the claim set is matched against the
        // latest snapshot.
        if use_segment_claims {
            self.ctx.evict_table_from_cache(catalog, database, table)?;
        }
        let mut tbl = self.ctx.get_table(catalog, database, table).await?;
        check_expected_table_id(tbl.get_id(), self.plan.expected_table_id)?;
        progress.init_from_table(&self.ctx, tbl.as_ref()).await;
        self.ctx
            .set_status_info(&progress.format_plan(round, linear_final_carry.scan_cursor()));
        // Temporary tables are session-local, and their IDs are intentionally unsupported by
        // the segment-claim and lock catalog APIs.
        let claim_manager =
            (use_segment_claims && !tbl.is_temp()).then(CoordinationManager::instance);
        let mut claim_retries = 0;
        let (parts, snapshot, claim_guard) = loop {
            check_maintenance_target(tbl.as_ref(), &self.plan.target)?;
            if tbl.cluster_key_meta().is_none() {
                return Err(ErrorCode::UnclusteredTable(format!(
                    "Unclustered table '{}.{}'",
                    database, table,
                )));
            }
            self.build_push_downs(push_downs, &tbl)?;

            let claimed_segments = if let Some(claim_manager) = &claim_manager {
                claim_manager
                    .claimed_segments(self.ctx.as_ref(), tbl.get_id())
                    .await?
            } else {
                HashSet::new()
            };
            let candidate = self
                .build_linear_candidate(
                    tbl.as_ref(),
                    push_downs,
                    *limit,
                    linear_final_carry,
                    &claimed_segments,
                )
                .await?;
            let Some((parts, snapshot, segments)) = candidate else {
                return Ok(ReclusterRoundOutcome::NoParts);
            };
            let Some(claim_manager) = &claim_manager else {
                break (parts, snapshot, None);
            };

            let claim = claim_manager
                .try_segment_claim(self.ctx.clone(), tbl.get_id(), segments)
                .await?;
            if claim.is_some() {
                break (parts, snapshot, claim);
            }

            metrics_inc_segment_claim_conflicts();
            if claim_retries >= MAX_SEGMENT_CLAIM_RETRIES {
                warn!(
                    event = "recluster.claim_retries_exhausted",
                    table_id = tbl.get_id(),
                    claim_retries;
                    "Recluster stopped at segment claim retry limit"
                );
                return Ok(ReclusterRoundOutcome::ClaimRetriesExhausted);
            }
            claim_retries += 1;

            // Let concurrent losers spread out before selecting another candidate set.
            linear_final_carry.reset();
            let delay_ms = rand::thread_rng().gen_range(5..=20);
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;

            self.ctx.evict_table_from_cache(catalog, database, table)?;
            tbl = self.ctx.get_table(catalog, database, table).await?;
            check_expected_table_id(tbl.get_id(), self.plan.expected_table_id)?;
        };
        progress.table_segments = snapshot.segments.len();
        let round_info = RoundProgressInfo::from_candidate(
            &parts,
            self.ctx.get_scan_progress_value().bytes as u64,
            self.ctx.get_write_progress_value().bytes as u64,
        );
        if !progress.track_whole_table && (round_info.rows > 0 || round_info.bytes > 0) {
            self.ctx.incr_total_scan_value(ProgressValues {
                rows: round_info.rows,
                bytes: round_info.bytes as usize,
            });
        }
        let is_range = round_info.is_range;
        let mut physical_plan =
            self.build_linear_plan(tbl.as_ref(), parts, snapshot, claim_manager.is_some())?;
        physical_plan.adjust_plan_id(&mut 0);
        let mut build_res =
            build_query_pipeline_without_render_result_set(&self.ctx, &physical_plan).await?;
        build_res.main_pipeline.add_lock_guard(claim_guard);
        {
            let ctx = self.ctx.clone();
            let catalog = self.plan.catalog.clone();
            let database = self.plan.database.clone();
            let table = self.plan.table.clone();
            build_res.main_pipeline.set_on_finished(always_callback(
                move |info: &ExecutionInfo| {
                    // Retain parent-write refresh hints and published output
                    // locations; index refresh filters out no-longer-live sources.
                    ctx.evict_table_from_cache(&catalog, &database, &table)?;

                    ctx.unload_spill_meta();
                    hook_clear_m_cte_temp_table(&ctx)?;
                    hook_vacuum_temp_files(&ctx)?;
                    // RECLUSTER FINAL runs independent pipelines under one query id.
                    // We allow hook vacuum to be best-effort for each round, and avoid
                    // carrying this round's spill progress into later rounds.
                    // Leftovers beyond the hook vacuum limit are handled by normal vacuum.
                    ctx.clear_cluster_spill_progress();
                    hook_disk_temp_dir(&ctx)?;
                    match &info.res {
                        Ok(_) => {
                            InterpreterClusteringHistory::write_log(
                                &ctx, start, &database, &table,
                            )?;

                            Ok(())
                        }
                        Err(error) => Err(error.clone()),
                    }
                },
            ));
        }

        debug_assert!(build_res.main_pipeline.is_complete_pipeline()?);

        let max_threads = settings.get_max_threads()? as usize;
        build_res.set_max_threads(max_threads);

        let executor_settings = ExecutorSettings::try_create(self.ctx.clone())?;

        let mut pipelines = build_res.sources_pipelines;
        pipelines.push(build_res.main_pipeline);

        let complete_executor =
            PipelineCompleteExecutor::from_pipelines(pipelines, executor_settings)?;
        self.ctx.set_executor(complete_executor.get_inner())?;
        self.ctx.set_status_info(&progress.format_running(
            round,
            &round_info,
            linear_final_carry.scan_cursor(),
            self.ctx.get_scan_progress_value().bytes as u64,
            self.ctx.get_write_progress_value().bytes as u64,
            "",
        ));
        let execution_result = {
            let exec_fut = complete_executor.execute();
            tokio::pin!(exec_fut);
            let mut ticker = tokio::time::interval(RECLUSTER_PROGRESS_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                tokio::select! {
                    res = &mut exec_fut => break res,
                    _ = ticker.tick() => {
                        let cur = self.ctx.get_status_info();
                        self.ctx.set_status_info(&progress.format_running(
                            round,
                            &round_info,
                            linear_final_carry.scan_cursor(),
                            self.ctx.get_scan_progress_value().bytes as u64,
                            self.ctx.get_write_progress_value().bytes as u64,
                            &cur,
                        ));
                    }
                }
            }
        };

        // Make sure the executor and any pipeline-held claim start releasing before an error is
        // returned to the FINAL loop for another round. Claim release remains asynchronous, so a
        // retry may rarely observe this round's claim and skip those segments. This best-effort
        // window is acceptable: refresh and task planning normally outlast claim cleanup, and any
        // skipped work remains eligible for a later recluster.
        drop(complete_executor);

        if let Err(err) = &execution_result
            && is_range
            && err.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW)
        {
            linear_final_carry.mark_range_exhausted();
        }
        execution_result?;
        Ok(ReclusterRoundOutcome::Committed)
    }

    async fn build_linear_candidate(
        &self,
        tbl: &dyn Table,
        push_downs: &mut Option<PushDownInfo>,
        limit: Option<usize>,
        linear_final_carry: &mut ReclusterFinalCarry,
        claimed_segments: &HashSet<String>,
    ) -> Result<Option<(ReclusterCandidate, Arc<TableSnapshot>, Vec<String>)>> {
        let fuse_table = FuseTable::try_from_table(tbl)?;
        // Missing `aggressive_recluster` marks a pre-option clustered table. Keep
        // those tables on the conservative strategy until CREATE/ALTER CLUSTER BY
        // materializes the option with value 1.
        let mode = if self.plan.is_final
            && fuse_table.get_option(FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER, 0u32) != 0
        {
            ReclusterMode::Aggressive
        } else {
            ReclusterMode::Conservative
        };
        let use_dist_range = self.plan.is_final
            && self.ctx.get_cluster().nodes.len() > 1
            && self
                .ctx
                .get_settings()
                .get_enable_distributed_range_recluster()?;
        let (candidate, snapshot, removed_segment_indexes) = if use_dist_range
            && let Some(plan) = fuse_table
                .plan_distributed_range_recluster(
                    self.ctx.clone(),
                    push_downs.clone(),
                    limit,
                    mode,
                    linear_final_carry,
                    claimed_segments,
                )
                .await?
        {
            let snapshot = plan.snapshot.clone();
            let removed = plan.removed_segment_indexes.clone();
            (
                ReclusterCandidate::DistributedRange(Box::new(plan)),
                snapshot,
                removed,
            )
        } else {
            let Some((parts, snapshot)) = fuse_table
                .do_recluster(
                    self.ctx.clone(),
                    push_downs.clone(),
                    limit,
                    mode,
                    linear_final_carry,
                    claimed_segments,
                )
                .await?
            else {
                return Ok(None);
            };
            if parts.is_empty() {
                return Ok(None);
            }
            let removed = parts.removed_segment_indexes.clone();
            (ReclusterCandidate::Linear(parts), snapshot, removed)
        };

        let claimed_sources = removed_segment_indexes
            .iter()
            .map(|index| {
                snapshot
                    .segments
                    .get(*index)
                    .map(|(location, _)| location.clone())
                    .ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "recluster source segment index {index} is outside snapshot"
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some((candidate, snapshot, claimed_sources)))
    }

    fn build_linear_plan(
        &self,
        tbl: &dyn Table,
        candidate: ReclusterCandidate,
        snapshot: Arc<TableSnapshot>,
        acquire_commit_lock: bool,
    ) -> Result<PhysicalPlan> {
        let table_meta_timestamps = self
            .ctx
            .get_table_meta_timestamps(tbl, Some(snapshot.clone()))?;
        let table_info = tbl.get_table_info().clone();
        let (
            mut input,
            is_distributed,
            remained_blocks,
            virtual_schemas,
            removed_segment_indexes,
            removed_segment_summary,
        ) = match candidate {
            ReclusterCandidate::Linear(parts) => {
                let placements = parts
                    .task_batches
                    .as_ref()
                    .map_or(parts.tasks.len(), Vec::len);
                let is_dist = !self.ctx.get_cluster().is_empty() && placements > 1;
                let plan = PhysicalPlan::new(Recluster {
                    tasks: parts.tasks,
                    task_batches: parts.task_batches,
                    table_meta_timestamps,
                    table_info: table_info.clone(),
                    meta: PhysicalPlanMeta::new("Recluster"),
                });
                (
                    plan,
                    is_dist,
                    parts.remained_blocks,
                    parts.virtual_schemas,
                    parts.removed_segment_indexes,
                    parts.removed_segment_summary,
                )
            }
            ReclusterCandidate::DistributedRange(plan) => {
                let fuse = FuseTable::try_from_table(tbl)?;
                let schema = fuse.schema_with_stream();
                let stats_gen = fuse.get_cluster_stats_gen(
                    self.ctx.clone(),
                    plan.level + 1,
                    fuse.get_block_thresholds(),
                    DataSchema::from(schema.clone()).into(),
                )?;
                let src_plan = DataSourcePlan {
                    source_info: DataSourceInfo::TableSource(table_info.clone()),
                    output_schema: schema,
                    description: plan.stats.get_description(&table_info.desc),
                    parts: plan.parts,
                    statistics: plan.stats,
                    tbl_args: fuse.table_args(),
                    push_downs: None,
                    internal_columns: None,
                    base_block_ids: None,
                    block_meta_options: BlockMetaOptions::default()
                        .set_update_stream_columns(fuse.change_tracking_enabled()),
                    table_index: usize::MAX,
                    scan_id: usize::MAX,
                };
                let source = PhysicalPlan::new(ReclusterRangeSource {
                    meta: PhysicalPlanMeta::new("ReclusterRangeSource"),
                    source: Box::new(src_plan),
                    table_info: table_info.clone(),
                    level: plan.level,
                    split_keys: plan.split_keys.clone(),
                    num_buckets: plan.num_buckets,
                    output_schema: DataSchemaRefExt::create(stats_gen.out_fields),
                });
                let shuffled = PhysicalPlan::new(Exchange {
                    input: source,
                    kind: FragmentKind::GlobalShuffle,
                    keys: vec![],
                    allow_adjust_parallelism: false,
                    ignore_exchange: false,
                    meta: PhysicalPlanMeta::new("Exchange"),
                });
                let node_ids = self
                    .ctx
                    .get_cluster()
                    .get_nodes()
                    .iter()
                    .map(|n| n.id.clone())
                    .collect();
                let sink = PhysicalPlan::new(ReclusterRangeSink {
                    meta: PhysicalPlanMeta::new("ReclusterRangeSink"),
                    input: shuffled,
                    table_info: table_info.clone(),
                    table_meta_timestamps,
                    level: plan.level,
                    total_rows: plan.total_rows,
                    total_bytes: plan.total_bytes,
                    total_compressed: plan.total_compressed,
                    split_keys: plan.split_keys,
                    buckets_per_node: plan.buckets_per_node,
                    node_ids,
                    tight_blocks_by_node: plan.tight_blocks_by_node,
                    virtual_column_layout: plan.virtual_column_layout,
                });
                (
                    sink,
                    true,
                    plan.remained_blocks,
                    plan.virtual_schemas,
                    plan.removed_segment_indexes,
                    plan.removed_segment_summary,
                )
            }
        };
        if is_distributed {
            input = PhysicalPlan::new(Exchange {
                input,
                kind: FragmentKind::Merge,
                keys: vec![],
                allow_adjust_parallelism: true,
                ignore_exchange: false,
                meta: PhysicalPlanMeta::new("Exchange"),
            });
        }

        Ok(PhysicalPlan::new(CommitSink {
            input,
            table_info,
            snapshot: Some(snapshot),
            commit_type: CommitType::Mutation {
                kind: MutationKind::Recluster,
                merge_meta: false,
            },
            update_stream_meta: vec![],
            table_meta_timestamps,
            recluster_info: Some(ReclusterInfoSideCar {
                merged_blocks: remained_blocks,
                virtual_schemas,
                removed_segment_indexes,
                removed_statistics: removed_segment_summary,
                acquire_commit_lock,
            }),
            meta: PhysicalPlanMeta::new("CommitSink"),
            expected_ttl: None,
        }))
    }

    fn build_push_downs(
        &self,
        push_downs: &mut Option<PushDownInfo>,
        tbl: &Arc<dyn Table>,
    ) -> Result<()> {
        if push_downs.is_none() {
            if let Some(expr) = &self.plan.selection {
                let settings = self.ctx.get_settings();
                let (mut bind_context, metadata) = bind_table(tbl.clone())?;
                let name_resolution_ctx = NameResolutionContext::try_from(settings.as_ref())?;
                let mut type_checker = TypeChecker::try_create(
                    &mut bind_context,
                    self.ctx.clone(),
                    &name_resolution_ctx,
                    metadata,
                    &[],
                    true,
                )?;
                let (scalar, _) = *type_checker.resolve(expr)?;
                // prepare the filter expression
                let filter = cast_expr_to_non_null_boolean(
                    scalar.as_expr_with(&|col| col.column_name.clone())?,
                )?;
                // prepare the inverse filter expression
                let inverted_filter = local_fn!("not").call(vec![filter.clone()])?;
                *push_downs = Some(PushDownInfo {
                    filters: Some(Filters {
                        filter: filter.as_remote_expr(),
                        inverted_filter: inverted_filter.as_remote_expr(),
                    }),
                    ..PushDownInfo::default()
                });
            }
        }
        Ok(())
    }
}

struct RoundProgressInfo {
    is_range: bool,
    blocks: usize,
    rows: usize,
    bytes: u64,
    scan_base: u64,
    write_base: u64,
    started_at: Instant,
}

impl RoundProgressInfo {
    fn from_candidate(candidate: &ReclusterCandidate, scan_base: u64, write_base: u64) -> Self {
        let (is_range, blocks, rows, bytes) = match candidate {
            ReclusterCandidate::DistributedRange(p) => (
                true,
                p.parts.len()
                    + p.tight_blocks_by_node
                        .iter()
                        .map(|t| t.parts.len())
                        .sum::<usize>(),
                p.total_rows,
                p.total_bytes as u64,
            ),
            ReclusterCandidate::Linear(p) => (
                false,
                p.tasks.iter().map(|t| t.parts.len()).sum(),
                p.tasks.iter().map(|t| t.total_rows).sum(),
                p.tasks.iter().map(|t| t.total_bytes as u64).sum(),
            ),
        };
        Self {
            is_range,
            blocks,
            rows,
            bytes,
            scan_base,
            write_base,
            started_at: Instant::now(),
        }
    }

    fn sub_stage(&self, write_bytes: u64, cur_status: &str) -> &'static str {
        if cur_status == "begin commit" || cur_status.starts_with("[FUSE-RECLUSTER] stage=commit") {
            return "commit";
        }
        if self.blocks == 0 {
            return "run(linear/repack)";
        }
        match (self.is_range, write_bytes > self.write_base) {
            (true, false) => "run(range/shuffle)",
            (true, true) => "run(range/sort_write)",
            (false, false) => "run(linear/scan_sort)",
            (false, true) => "run(linear/write)",
        }
    }
}

struct ReclusterProgress {
    start: Instant,
    track_whole_table: bool,
    initialized: bool,
    table_bytes: u64,
    table_segments: usize,
}

impl ReclusterProgress {
    fn new(track_whole_table: bool) -> Self {
        Self {
            start: Instant::now(),
            track_whole_table,
            initialized: false,
            table_bytes: 0,
            table_segments: 0,
        }
    }

    async fn init_from_table(&mut self, ctx: &Arc<QueryContext>, tbl: &dyn Table) {
        if !self.track_whole_table || self.initialized {
            return;
        }
        self.initialized = true;
        let Ok(fuse) = FuseTable::try_from_table(tbl) else {
            return;
        };
        let Ok(Some(snap)) = fuse
            .read_table_snapshot_with_policy(ctx.cache_policy())
            .await
        else {
            return;
        };
        self.table_bytes = snap.summary.uncompressed_byte_size;
        self.table_segments = snap.segments.len();
        if snap.summary.row_count > 0 || self.table_bytes > 0 {
            ctx.incr_total_scan_value(ProgressValues {
                rows: snap.summary.row_count as usize,
                bytes: self.table_bytes as usize,
            });
        }
    }

    fn format_plan(&self, round: usize, seg_cursor: usize) -> String {
        self.format_plan_at(round, seg_cursor, self.start.elapsed())
    }

    fn format_plan_at(&self, round: usize, seg_cursor: usize, elapsed: Duration) -> String {
        let elapsed = format_duration(elapsed);
        if self.table_segments > 0 {
            let cur = seg_cursor.min(self.table_segments);
            let pct = cur as f64 * 100.0 / self.table_segments as f64;
            format!(
                "[FUSE-RECLUSTER] stage=plan round={round} | segs={cur}/{} ({pct:.1}%) | elapsed={elapsed}",
                self.table_segments
            )
        } else {
            format!("[FUSE-RECLUSTER] stage=plan round={round} | elapsed={elapsed}")
        }
    }

    fn format_running(
        &self,
        round: usize,
        r: &RoundProgressInfo,
        seg_cursor: usize,
        scan_bytes: u64,
        write_bytes: u64,
        cur_status: &str,
    ) -> String {
        self.format_running_at(
            round,
            r,
            seg_cursor,
            scan_bytes,
            write_bytes,
            cur_status,
            self.start.elapsed(),
            r.started_at.elapsed(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn format_running_at(
        &self,
        round: usize,
        r: &RoundProgressInfo,
        seg_cursor: usize,
        scan_bytes: u64,
        write_bytes: u64,
        cur_status: &str,
        elapsed: Duration,
        round_elapsed: Duration,
    ) -> String {
        let stage = r.sub_stage(write_bytes, cur_status);
        let (done, target, rate_elapsed) = if self.track_whole_table && self.table_bytes > 0 {
            (
                scan_bytes.saturating_add(write_bytes) / 2,
                self.table_bytes,
                elapsed,
            )
        } else {
            let rs = scan_bytes.saturating_sub(r.scan_base).min(r.bytes);
            let rw = write_bytes.saturating_sub(r.write_base).min(r.bytes);
            (rs.saturating_add(rw) / 2, r.bytes, round_elapsed)
        };
        let mut parts = vec![format!("[FUSE-RECLUSTER] stage={stage} round={round}")];
        if let Some(p) = format_pct_and_target(done, target) {
            parts.push(p);
        }
        if r.blocks > 0 {
            parts.push(format!("wave={}blks({})", r.blocks, format_bytes(r.bytes)));
        }
        if self.table_segments > 0 {
            parts.push(format!(
                "segs={}/{}",
                seg_cursor.min(self.table_segments),
                self.table_segments
            ));
        }
        let metrics = format_io_rate_eta(scan_bytes, write_bytes, done, target, rate_elapsed);
        parts.push(format!("{metrics} elapsed={}", format_duration(elapsed)));
        parts.join(" | ")
    }

    fn format_round_done(
        &self,
        round: usize,
        committed: usize,
        seg_cursor: usize,
        scan_bytes: u64,
        write_bytes: u64,
    ) -> String {
        self.format_round_done_at(
            round,
            committed,
            seg_cursor,
            scan_bytes,
            write_bytes,
            self.start.elapsed(),
        )
    }

    fn format_round_done_at(
        &self,
        round: usize,
        committed: usize,
        seg_cursor: usize,
        scan_bytes: u64,
        write_bytes: u64,
        elapsed: Duration,
    ) -> String {
        let done = scan_bytes.saturating_add(write_bytes) / 2;
        let mut parts = vec![format!(
            "[FUSE-RECLUSTER] stage=round_done round={round} committed={committed}"
        )];
        if self.track_whole_table
            && let Some(p) = format_pct_and_target(done, self.table_bytes)
        {
            parts.push(p);
        }
        if self.table_segments > 0 {
            let cur = seg_cursor.min(self.table_segments);
            parts.push(format!("segs={cur}/{}", self.table_segments));
        }
        let target = if self.track_whole_table {
            self.table_bytes
        } else {
            0
        };
        let metrics = format_io_rate_eta(scan_bytes, write_bytes, done, target, elapsed);
        parts.push(format!("{metrics} elapsed={}", format_duration(elapsed)));
        parts.join(" | ")
    }

    fn format_maintenance(
        &self,
        stage: &str,
        round: usize,
        committed: usize,
        seg_cursor: usize,
    ) -> String {
        let elapsed = format_duration(self.start.elapsed());
        if self.table_segments > 0 {
            let cur = seg_cursor.min(self.table_segments);
            format!(
                "[FUSE-RECLUSTER] stage={stage} round={round} committed={committed} | segs={cur}/{} | elapsed={elapsed}",
                self.table_segments
            )
        } else {
            format!(
                "[FUSE-RECLUSTER] stage={stage} round={round} committed={committed} | elapsed={elapsed}"
            )
        }
    }

    fn format_done(
        &self,
        rounds: usize,
        committed: usize,
        reason: &str,
        scan_bytes: u64,
        write_bytes: u64,
    ) -> String {
        let elapsed = self.start.elapsed();
        let done = scan_bytes.saturating_add(write_bytes) / 2;
        let metrics = format_io_rate_eta(scan_bytes, write_bytes, done, 0, elapsed);
        format!(
            "[FUSE-RECLUSTER] stage=done rounds={rounds} committed={committed} reason={reason} | {metrics} elapsed={}",
            format_duration(elapsed)
        )
    }
}

fn format_pct_and_target(done: u64, target: u64) -> Option<String> {
    if target == 0 {
        return None;
    }
    if done <= target {
        let pct = done as f64 * 100.0 / target as f64;
        Some(format!(
            "{pct:.1}% ({}/{})",
            format_bytes(done),
            format_bytes(target)
        ))
    } else {
        Some(format!("table={}", format_bytes(target)))
    }
}

fn format_io_rate_eta(
    scan_bytes: u64,
    write_bytes: u64,
    done: u64,
    target: u64,
    elapsed: Duration,
) -> String {
    let mut out = format!(
        "scan={} write={}",
        format_bytes(scan_bytes),
        format_bytes(write_bytes)
    );
    let secs = elapsed.as_secs_f64();
    if secs >= 2.0 && done > 0 {
        let rate = done as f64 / secs;
        out.push_str(&format!(" {}/s", format_bytes(rate as u64)));
        if target > done && rate > 1.0 {
            let eta_secs = ((target - done) as f64 / rate).ceil() as u64;
            out.push_str(&format!(
                " eta={}",
                format_duration(Duration::from_secs(eta_secs))
            ));
        }
    }
    out
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    const TIB: f64 = GIB * 1024.0;
    let b = bytes as f64;
    if b >= TIB {
        format!("{:.2}TiB", b / TIB)
    } else if b >= GIB {
        format!("{:.1}GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.1}MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1}KiB", b / KIB)
    } else {
        format!("{bytes}B")
    }
}

fn format_duration(d: Duration) -> String {
    let s = d.as_secs();
    if s >= 3600 {
        format!("{}h{}m", s / 3600, (s % 3600) / 60)
    } else if s >= 60 {
        format!("{}m{}s", s / 60, s % 60)
    } else {
        format!("{s}s")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_bytes_and_duration() {
        assert_eq!(format_bytes(512), "512B");
        assert_eq!(format_bytes(1536), "1.5KiB");
        assert_eq!(format_bytes(512 << 20), "512.0MiB");
        assert_eq!(format_bytes(150 << 30), "150.0GiB");
        assert_eq!(format_bytes(3u64 << 40), "3.00TiB");

        assert_eq!(format_duration(Duration::from_secs(0)), "0s");
        assert_eq!(format_duration(Duration::from_secs(45)), "45s");
        assert_eq!(format_duration(Duration::from_secs(210)), "3m30s");
        assert_eq!(format_duration(Duration::from_secs(4320)), "1h12m");
    }

    #[test]
    fn test_recluster_progress_stages_and_eta() {
        let mut p = ReclusterProgress::new(true);
        p.table_bytes = 150 << 30;
        p.table_segments = 500;
        let t30 = Duration::from_secs(30);

        let plan = p.format_plan_at(1, 100, Duration::from_secs(2));
        assert!(plan.contains("stage=plan round=1"));
        assert!(plan.contains("segs=100/500 (20.0%)"));

        let r = RoundProgressInfo {
            is_range: true,
            blocks: 765,
            rows: 1_000_000,
            bytes: 150 << 30,
            scan_base: 0,
            write_base: 0,
            started_at: Instant::now(),
        };
        // Shuffle stage: 150 GiB scanned, 0 written -> 50% done -> eta=30s
        let shuf = p.format_running_at(1, &r, 100, 150 << 30, 0, "", t30, t30);
        assert!(shuf.contains("stage=run(range/shuffle)"));
        assert!(shuf.contains("50.0% (75.0GiB/150.0GiB)"));
        assert!(shuf.contains("wave=765blks(150.0GiB)"));
        assert!(shuf.contains("eta=30s"));

        // Sort/write stage: write > write_base -> 75% done in 30s -> eta=10s
        let sw = p.format_running_at(1, &r, 100, 150 << 30, 75 << 30, "", t30, t30);
        assert!(sw.contains("stage=run(range/sort_write)"));
        assert!(sw.contains("75.0% (112.5GiB/150.0GiB)"));
        assert!(sw.contains("eta=10s"));

        // Commit stage preserved once SinkCommit enters commit
        let cm = p.format_running_at(1, &r, 100, 150 << 30, 150 << 30, "begin commit", t30, t30);
        assert!(cm.contains("stage=commit"));
        assert!(cm.contains("100.0%"));
        assert!(!cm.contains("eta="));

        // Multi-pass overflow (>100% of table_bytes) never shows >100% or negative ETA
        let over = p.format_round_done_at(2, 2, 250, 200 << 30, 180 << 30, t30);
        assert!(over.contains("stage=round_done round=2 committed=2"));
        assert!(over.contains("table=150.0GiB"));
        assert!(!over.contains("eta="));

        // Done stage
        let done = p.format_done(2, 2, "no_recluster_parts", 150 << 30, 150 << 30);
        assert!(done.contains("stage=done rounds=2 committed=2 reason=no_recluster_parts"));
    }

    #[test]
    fn test_recluster_progress_single_round_and_repack() {
        let p = ReclusterProgress::new(false);
        let t10 = Duration::from_secs(10);
        let r = RoundProgressInfo {
            is_range: false,
            blocks: 0,
            rows: 0,
            bytes: 0,
            scan_base: 0,
            write_base: 0,
            started_at: Instant::now(),
        };
        let rep = p.format_running_at(1, &r, 0, 0, 0, "", t10, t10);
        assert!(rep.contains("stage=run(linear/repack)"));
        assert!(!rep.contains("eta="));

        // Non-FINAL / filtered round computes progress against current round bytes.
        let r2 = RoundProgressInfo {
            is_range: false,
            blocks: 12,
            rows: 1000,
            bytes: 20 << 30,
            scan_base: 5 << 30,
            write_base: 5 << 30,
            started_at: Instant::now(),
        };
        let lin = p.format_running_at(2, &r2, 0, 25 << 30, 5 << 30, "", t10, t10);
        assert!(lin.contains("stage=run(linear/scan_sort)"));
        assert!(lin.contains("50.0% (10.0GiB/20.0GiB)"));
        assert!(lin.contains("eta=10s"));
    }
}
