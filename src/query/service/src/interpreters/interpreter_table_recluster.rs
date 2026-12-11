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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::SystemTime;

use databend_common_catalog::plan::BlockMetaOptions;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::ReclusterInfoSideCar;
use databend_common_catalog::plan::ReclusterParts;
use databend_common_catalog::table::Table;
use databend_common_config::GlobalConfig;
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
use databend_common_settings::OutofMemoryBehavior;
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
use databend_storages_common_cache::TempDirManager;
use databend_storages_common_table_meta::meta::TableSnapshot;
use log::error;
use log::info;
use log::warn;
use rand::Rng;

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
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;
use crate::sessions::TableContextTelemetry;

const MAX_SEGMENT_CLAIM_RETRIES: usize = 3;
/// Committed FINAL rounds between two segment zone map refreshes; the rounds
/// after the last refresh are covered once the statement ends.
const ZONE_MAP_REFRESH_ROUNDS: usize = 10;

#[derive(Debug, PartialEq, Eq)]
enum ReclusterRoundOutcome {
    Committed,
    NoParts,
    ClaimRetriesExhausted,
}

enum ReclusterCandidate {
    Linear {
        parts: ReclusterParts,
        snapshot: Arc<TableSnapshot>,
    },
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
                    .execute_recluster(&mut push_downs, &mut linear_final_carry)
                    .await;

                match res {
                    Ok(outcome) => {
                        // The full pass ends when only blocks it wrote remain.
                        if let Some(reason) = outcome.stop_reason() {
                            break (Ok(()), reason);
                        }
                        committed_rounds += 1;
                        // A FINAL recluster may run for a long time, so the segment
                        // zone map is refreshed along the way, not only at the end.
                        if committed_rounds % ZONE_MAP_REFRESH_ROUNDS == 0 {
                            self.refresh_segment_zone_map().await;
                            zone_map_rounds = committed_rounds;
                        }
                    }
                    Err(e) => {
                        if is_final
                            && matches!(
                                e.code(),
                                ErrorCode::LEASE_EXPIRED
                                    | ErrorCode::TABLE_ALREADY_LOCKED
                                    | ErrorCode::TABLE_VERSION_MISMATCHED
                                    | ErrorCode::UNRESOLVABLE_CONFLICT
                            )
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
                ctx.set_status_info(&format!(
                    "[FUSE-RECLUSTER] Executed rounds={} committed_rounds={} elapsed={:?}",
                    rounds, committed_rounds, elapsed_time,
                ));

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
                self.refresh_segment_zone_map().await;
            }
            if committed_rounds > 0 {
                self.vacuum_table_history().await;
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
        push_downs: &mut Option<PushDownInfo>,
        linear_final_carry: &mut ReclusterFinalCarry,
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
        // Temporary tables are session-local, and their IDs are intentionally unsupported by
        // the segment-claim and lock catalog APIs.
        let claim_manager =
            (use_segment_claims && !tbl.is_temp()).then(CoordinationManager::instance);
        let mut claim_retries = 0;
        let use_distributed_range = self.plan.is_final
            && self.ctx.get_cluster().nodes.len() > 1
            && settings.get_enable_distributed_range_recluster()?;
        let (candidate, claim_guard) = loop {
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
            let planned = if use_distributed_range {
                self.build_distributed_range_candidate(
                    tbl.as_ref(),
                    push_downs,
                    *limit,
                    linear_final_carry,
                    &claimed_segments,
                )
                .await?
            } else {
                None
            };
            let planned = match planned {
                Some((plan, segments)) => Some((
                    ReclusterCandidate::DistributedRange(Box::new(plan)),
                    segments,
                )),
                None => self
                    .build_linear_candidate(
                        tbl.as_ref(),
                        push_downs,
                        *limit,
                        linear_final_carry,
                        &claimed_segments,
                    )
                    .await?
                    .map(|(parts, snapshot, segments)| {
                        (ReclusterCandidate::Linear { parts, snapshot }, segments)
                    }),
            };
            let Some((candidate, segments)) = planned else {
                return Ok(ReclusterRoundOutcome::NoParts);
            };
            let Some(claim_manager) = &claim_manager else {
                break (candidate, None);
            };

            let claim = claim_manager
                .try_segment_claim(self.ctx.clone(), tbl.get_id(), segments)
                .await?;
            if claim.is_some() {
                break (candidate, claim);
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
        let is_distributed_range = matches!(candidate, ReclusterCandidate::DistributedRange(_));
        let remote_spill_observed = Arc::new(AtomicBool::new(false));
        let mut physical_plan = match candidate {
            ReclusterCandidate::Linear { parts, snapshot } => {
                self.build_linear_plan(tbl.as_ref(), parts, snapshot, claim_manager.is_some())?
            }
            ReclusterCandidate::DistributedRange(plan) => {
                self.build_distributed_range_plan(tbl.as_ref(), *plan, claim_manager.is_some())?
            }
        };
        physical_plan.adjust_plan_id(&mut 0);
        let mut build_res =
            build_query_pipeline_without_render_result_set(&self.ctx, &physical_plan).await?;
        build_res.main_pipeline.add_lock_guard(claim_guard);
        {
            let ctx = self.ctx.clone();
            let catalog = self.plan.catalog.clone();
            let database = self.plan.database.clone();
            let table = self.plan.table.clone();
            let remote_spill_observed = remote_spill_observed.clone();
            build_res.main_pipeline.set_on_finished(always_callback(
                move |info: &ExecutionInfo| {
                    // Retain parent-write refresh hints and published output
                    // locations; index refresh filters out no-longer-live sources.
                    ctx.evict_table_from_cache(&catalog, &database, &table)?;

                    ctx.unload_spill_meta();
                    hook_clear_m_cte_temp_table(&ctx)?;
                    if is_distributed_range && ctx.get_total_spill_progress().file_nums > 0 {
                        remote_spill_observed.store(true, Ordering::Relaxed);
                    }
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
        let execution_result = complete_executor.execute().await;

        // Make sure the executor and any pipeline-held claim start releasing before an error is
        // returned to the FINAL loop for another round. Claim release remains asynchronous, so a
        // retry may rarely observe this round's claim and skip those segments. This best-effort
        // window is acceptable: refresh and task planning normally outlast claim cleanup, and any
        // skipped work remains eligible for a later recluster.
        drop(complete_executor);

        if remote_spill_observed.load(Ordering::Relaxed) {
            warn!(
                event = "recluster.range_nvme_backoff",
                database = database.as_str(),
                table = table.as_str();
                "Distributed range recluster observed remote spill fallback; disabling NVMe wave expansion for remaining rounds"
            );
            linear_final_carry.disable_local_spill();
        }

        execution_result?;
        Ok(ReclusterRoundOutcome::Committed)
    }

    fn recluster_mode(&self, fuse_table: &FuseTable) -> ReclusterMode {
        // Missing `aggressive_recluster` marks a pre-option clustered table. Keep
        // those tables on the conservative strategy until CREATE/ALTER CLUSTER BY
        // materializes the option with value 1.
        if self.plan.is_final && fuse_table.get_option(FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER, 0u32) != 0
        {
            ReclusterMode::Aggressive
        } else {
            ReclusterMode::Conservative
        }
    }

    fn resolve_claimed_sources(
        snapshot: &TableSnapshot,
        removed_segment_indexes: &[usize],
    ) -> Result<Vec<String>> {
        removed_segment_indexes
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
            .collect()
    }

    async fn build_distributed_range_candidate(
        &self,
        tbl: &dyn Table,
        push_downs: &mut Option<PushDownInfo>,
        limit: Option<usize>,
        linear_final_carry: &mut ReclusterFinalCarry,
        claimed_segments: &HashSet<String>,
    ) -> Result<Option<(DistributedRangeReclusterPlan, Vec<String>)>> {
        let fuse_table = FuseTable::try_from_table(tbl)?;
        let mode = self.recluster_mode(fuse_table);
        let settings = self.ctx.get_settings();
        let local_spill_budget_per_node = if !linear_final_carry.local_spill_disabled()
            && self.ctx.get_enable_sort_spill()
            && (settings.get_max_query_memory_usage()? == 0
                || matches!(
                    settings.get_query_out_of_memory_behavior()?,
                    OutofMemoryBehavior::Spilling
                )) {
            let sort_limit = GlobalConfig::instance().spill.sort_spill_bytes_limit();
            TempDirManager::instance().available_disk_bytes(sort_limit)
        } else {
            0
        };
        let Some(plan) = fuse_table
            .plan_distributed_range_recluster(
                self.ctx.clone(),
                push_downs.clone(),
                limit,
                mode,
                linear_final_carry,
                claimed_segments,
                local_spill_budget_per_node,
            )
            .await?
        else {
            return Ok(None);
        };
        let claimed_sources =
            Self::resolve_claimed_sources(&plan.snapshot, &plan.removed_segment_indexes)?;
        Ok(Some((plan, claimed_sources)))
    }

    async fn build_linear_candidate(
        &self,
        tbl: &dyn Table,
        push_downs: &mut Option<PushDownInfo>,
        limit: Option<usize>,
        linear_final_carry: &mut ReclusterFinalCarry,
        claimed_segments: &HashSet<String>,
    ) -> Result<Option<(ReclusterParts, Arc<TableSnapshot>, Vec<String>)>> {
        let fuse_table = FuseTable::try_from_table(tbl)?;
        let mode = self.recluster_mode(fuse_table);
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

        let claimed_sources =
            Self::resolve_claimed_sources(&snapshot, &parts.removed_segment_indexes)?;
        Ok(Some((parts, snapshot, claimed_sources)))
    }

    fn build_distributed_range_plan(
        &self,
        tbl: &dyn Table,
        plan: DistributedRangeReclusterPlan,
        acquire_commit_lock: bool,
    ) -> Result<PhysicalPlan> {
        let fuse_table = FuseTable::try_from_table(tbl)?;
        let table_meta_timestamps = self
            .ctx
            .get_table_meta_timestamps(tbl, Some(plan.snapshot.clone()))?;
        let table_info = tbl.get_table_info().clone();
        let schema = fuse_table.schema_with_stream();
        let cluster_stats_gen = fuse_table.get_cluster_stats_gen(
            self.ctx.clone(),
            plan.level + 1,
            fuse_table.get_block_thresholds(),
            DataSchema::from(schema.clone()).into(),
        )?;
        let output_schema = DataSchemaRefExt::create(cluster_stats_gen.out_fields);
        let description = plan.stats.get_description(&table_info.desc);
        let data_source_plan = DataSourcePlan {
            source_info: DataSourceInfo::TableSource(table_info.clone()),
            output_schema: schema,
            parts: plan.parts,
            statistics: plan.stats,
            description,
            tbl_args: fuse_table.table_args(),
            push_downs: None,
            internal_columns: None,
            base_block_ids: None,
            block_meta_options: BlockMetaOptions::default()
                .set_update_stream_columns(fuse_table.change_tracking_enabled()),
            table_index: usize::MAX,
            scan_id: usize::MAX,
        };

        let split_keys = plan.split_keys;
        let source = PhysicalPlan::new(ReclusterRangeSource {
            meta: PhysicalPlanMeta::new("ReclusterRangeSource"),
            source: Box::new(data_source_plan),
            table_info: table_info.clone(),
            level: plan.level,
            split_keys: split_keys.clone(),
            num_buckets: plan.num_buckets,
            output_schema,
        });
        let shuffled = PhysicalPlan::new(Exchange {
            input: source,
            kind: FragmentKind::GlobalShuffle,
            keys: vec![],
            allow_adjust_parallelism: false,
            ignore_exchange: false,
            meta: PhysicalPlanMeta::new("Exchange"),
        });
        let sink = PhysicalPlan::new(ReclusterRangeSink {
            meta: PhysicalPlanMeta::new("ReclusterRangeSink"),
            input: shuffled,
            table_info: table_info.clone(),
            table_meta_timestamps,
            level: plan.level,
            total_rows: plan.total_rows,
            total_bytes: plan.total_bytes,
            total_compressed: plan.total_compressed,
            split_keys,
            virtual_column_layout: plan.virtual_column_layout,
        });
        let merged = PhysicalPlan::new(Exchange {
            input: sink,
            kind: FragmentKind::Merge,
            keys: vec![],
            allow_adjust_parallelism: true,
            ignore_exchange: false,
            meta: PhysicalPlanMeta::new("Exchange"),
        });

        Ok(PhysicalPlan::new(CommitSink {
            input: merged,
            table_info,
            snapshot: Some(plan.snapshot),
            commit_type: CommitType::Mutation {
                kind: MutationKind::Recluster,
                merge_meta: false,
            },
            update_stream_meta: vec![],
            table_meta_timestamps,
            recluster_info: Some(ReclusterInfoSideCar {
                merged_blocks: plan.remained_blocks,
                virtual_schemas: plan.virtual_schemas,
                removed_segment_indexes: plan.removed_segment_indexes,
                removed_statistics: plan.removed_segment_summary,
                acquire_commit_lock,
            }),
            meta: PhysicalPlanMeta::new("CommitSink"),
            expected_ttl: None,
        }))
    }

    fn build_linear_plan(
        &self,
        tbl: &dyn Table,
        parts: ReclusterParts,
        snapshot: Arc<TableSnapshot>,
        acquire_commit_lock: bool,
    ) -> Result<PhysicalPlan> {
        let table_meta_timestamps = self
            .ctx
            .get_table_meta_timestamps(tbl, Some(snapshot.clone()))?;
        let table_info = tbl.get_table_info().clone();
        let ReclusterParts {
            tasks,
            task_batches,
            remained_blocks,
            virtual_schemas,
            removed_segment_indexes,
            removed_segment_summary,
        } = parts;
        // Keep a single batch local, even if it contains multiple tasks.
        // Distributed placement preserves whole batches; unbatched strategies
        // route one task per node.
        let placements = task_batches.as_ref().map_or(tasks.len(), Vec::len);
        let is_distributed = !self.ctx.get_cluster().is_empty() && placements > 1;
        let mut input = PhysicalPlan::new(Recluster {
            tasks,
            task_batches,
            table_meta_timestamps,
            table_info: table_info.clone(),
            meta: PhysicalPlanMeta::new("Recluster"),
        });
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
