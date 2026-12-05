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
use std::time::SystemTime;

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::MemoryMeter;
use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::ReclusterInfoSideCar;
use databend_common_catalog::plan::ReclusterParts;
use databend_common_catalog::table::Table;
use databend_common_config::MIN_TABLE_MAINTENANCE_GRANT_BYTES;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::type_check::check_function;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_license::license::Feature::Vacuum;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_metrics::storage::metrics_inc_segment_claim_conflicts;
use databend_common_metrics::table_maintenance::record_placement;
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
use databend_common_storages_fuse::operations::ReclusterFinalCarry;
use databend_common_storages_fuse::operations::ReclusterMode;
use databend_common_storages_fuse::operations::ReclusterScan;
use databend_common_storages_fuse::operations::VectorFinalPlan;
use databend_common_storages_fuse::operations::is_auto_vacuum_enabled;
use databend_common_storages_fuse::operations::recluster_node_budget;
use databend_common_storages_fuse::operations::vector_final_plan;
use databend_common_storages_fuse::segment_zone_map::RefreshOutcome;
use databend_enterprise_vacuum_handler::get_vacuum_handler;
use databend_storages_common_table_meta::meta::TableSnapshot;
use log::error;
use log::info;
use log::warn;
use rand::Rng;

use crate::clusters::Cluster;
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
use crate::physical_plans::Recluster;
use crate::pipelines::PipelineBuildResult;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelineCompleteExecutor;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;
use crate::sessions::TableContextTelemetry;

const MAX_SEGMENT_CLAIM_RETRIES: usize = 3;
/// Committed rounds between two segment zone map refreshes; the rounds after the
/// last refresh are covered once the job finishes.
const ZONE_MAP_REFRESH_ROUNDS: usize = 10;

/// Result of one recluster round, the unit a recluster job advances by.
#[derive(Debug)]
pub(crate) enum ReclusterRoundOutcome {
    Committed,
    ScanProgress,
    NoParts,
    ClaimRetriesExhausted,
    /// The round lost a retryable race with a concurrent change. The job keeps its
    /// progress, so a later round continues from the same position.
    Conflict(ErrorCode),
}

impl ReclusterRoundOutcome {
    fn stop_reason(&self) -> Option<&'static str> {
        match self {
            Self::Committed | Self::ScanProgress | Self::Conflict(_) => None,
            Self::NoParts => Some("no_recluster_parts"),
            Self::ClaimRetriesExhausted => Some("claim_retries_exhausted"),
        }
    }
}

/// Errors a round hits when it races a concurrent change. Retrying replans on the
/// latest snapshot.
fn is_retryable_conflict(e: &ErrorCode) -> bool {
    matches!(
        e.code(),
        ErrorCode::LEASE_EXPIRED
            | ErrorCode::TABLE_ALREADY_LOCKED
            | ErrorCode::TABLE_VERSION_MISMATCHED
            | ErrorCode::UNRESOLVABLE_CONFLICT
    )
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
            let start = SystemTime::now();
            let timeout = Duration::from_secs(recluster_timeout_secs);
            let is_final = self.plan.is_final;
            // One statement drives one job; a new FINAL statement starts from the table
            // head again.
            let mut job = ReclusterJob::new(self.plan.clone(), self.allow_segment_claims);
            let vector_plan = job
                .prepare_final(&ctx)
                .await
                .map_err(|e| e.with_context("failed to execute"))?;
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
                match job.run_round(&ctx).await {
                    Ok(ReclusterRoundOutcome::Conflict(e)) if is_final => {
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
                    }
                    Ok(ReclusterRoundOutcome::Conflict(e)) | Err(e) => {
                        error!(
                            event = "recluster.failed",
                            round = rounds,
                            code = e.code(),
                            error :? = e;
                            "Recluster round failed"
                        );
                        break (Err(e), "error");
                    }
                    Ok(outcome) => {
                        // The full pass ends when only blocks it wrote remain.
                        if let Some(reason) = outcome.stop_reason() {
                            break (Ok(()), reason);
                        }
                    }
                }

                let elapsed_time = SystemTime::now().duration_since(start).unwrap_or_default();
                ctx.set_status_info(&format!(
                    "[FUSE-RECLUSTER] Executed rounds={} committed_rounds={} elapsed={:?}",
                    rounds, job.committed_rounds, elapsed_time,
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
                committed_rounds = job.committed_rounds,
                stop_reason,
                success = result.is_ok(),
                elapsed :? = SystemTime::now().duration_since(start).unwrap_or_default();
                "Recluster finished"
            );

            job.finish(&ctx).await;

            result?;
            Ok(PipelineBuildResult::create())
        })
    }
}

/// Progress of one recluster job across its rounds. The job holds no query context;
/// each round runs on the context it is given.
pub(crate) struct ReclusterJob {
    plan: ReclusterPlan,
    allow_segment_claims: bool,
    push_downs: Option<PushDownInfo>,
    carry: ReclusterFinalCarry,
    committed_rounds: usize,
    zone_map_rounds: usize,
    background_cluster_key_id: Option<u32>,
    retained_full_pass_bytes: u64,
}

impl ReclusterJob {
    pub(crate) fn background(plan: ReclusterPlan, cluster_key_id: u32) -> Self {
        let mut job = Self::new(plan, true);
        job.background_cluster_key_id = Some(cluster_key_id);
        job
    }

    pub(crate) fn set_target_name(&mut self, database: String, table: String) {
        self.plan.database = database;
        self.plan.table = table;
    }

    fn new(plan: ReclusterPlan, allow_segment_claims: bool) -> Self {
        Self {
            plan,
            allow_segment_claims,
            push_downs: None,
            carry: ReclusterFinalCarry::default(),
            committed_rounds: 0,
            zone_map_rounds: 0,
            background_cluster_key_id: None,
            retained_full_pass_bytes: 0,
        }
    }

    pub(crate) fn has_committed(&self) -> bool {
        self.committed_rounds > 0
    }

    pub(crate) fn retained_full_pass_bytes(&self) -> u64 {
        self.retained_full_pass_bytes
    }

    /// Decide the vector FINAL scope once, before the first round of the job.
    pub(crate) async fn prepare_final(
        &mut self,
        ctx: &Arc<QueryContext>,
    ) -> Result<VectorFinalPlan> {
        let ReclusterPlan {
            catalog,
            database,
            table,
            ..
        } = &self.plan;
        // LIMIT 0 does no work. A WHERE selection keeps the level-0 round strategy,
        // since the initial scan cannot distinguish its selected segments.
        if !self.plan.is_final || self.plan.limit == Some(0) || self.plan.selection.is_some() {
            return Ok(VectorFinalPlan::Rounds);
        }
        if self.background_cluster_key_id.is_none() {
            // The hook has already refreshed and validated its target in this context.
            ctx.evict_table_from_cache(catalog, database, table)?;
        }
        let tbl = ctx.get_table(catalog, database, table).await?;
        check_expected_table_id(tbl.get_id(), self.plan.expected_table_id)?;
        let Ok(fuse_table) = FuseTable::try_from_table(tbl.as_ref()) else {
            return Ok(VectorFinalPlan::Rounds);
        };
        let Some(blocks) = fuse_table.vector_recluster_blocks(ctx.clone()).await? else {
            return Ok(VectorFinalPlan::Rounds);
        };
        let plan = vector_final_plan(&blocks);
        if plan == VectorFinalPlan::FullPass {
            let init = || {
                let blocks: HashSet<_> = blocks.into_iter().map(|block| block.location).collect();
                let count = blocks.len();
                self.carry.start_vector_full_pass(blocks);
                count
            };
            let blocks = if self.background_cluster_key_id.is_some() {
                // The set is immutable across units. Measure its own allocation, a
                // lower bound that excludes path strings moved in from the scan.
                let mut meter = MemoryMeter::default();
                let count = meter.track(init);
                self.retained_full_pass_bytes = meter.bytes() as u64;
                count
            } else {
                init()
            };
            info!(event = "recluster.vector_full_pass", blocks; "Recluster starts the vector full pass");
        }
        Ok(plan)
    }

    pub(crate) fn reset_candidates(&mut self) {
        self.carry.reset_candidates();
    }

    /// Run one round: plan on the latest snapshot, rewrite, and commit. A retryable
    /// conflict is reported as [`ReclusterRoundOutcome::Conflict`] and keeps the
    /// job's progress.
    pub(crate) async fn run_round(
        &mut self,
        ctx: &Arc<QueryContext>,
    ) -> Result<ReclusterRoundOutcome> {
        let mut push_downs = self.push_downs.take();
        let mut carry = std::mem::take(&mut self.carry);
        let background = self.background_cluster_key_id.is_some();
        let cluster = ctx.get_cluster();
        let result = match self.place_round(ctx).await {
            Ok((node_input_limit, peers)) => {
                let result = self
                    .execute_recluster(ctx, &mut push_downs, &mut carry, node_input_limit)
                    .await;
                if peers > 0
                    && result
                        .as_ref()
                        .is_err_and(|error| error.code() == ErrorCode::NO_RESOURCES_AVAILABLE)
                {
                    record_placement("rejected", 1);
                }
                result
            }
            Err(error) => Err(error),
        };
        // A statement's next round places itself again; later steps use the whole cluster.
        ctx.set_cluster(cluster);
        if background {
            // The next hook unit gets a fresh grant. Release candidate metadata and
            // decode workers even on error, but keep the vector FINAL block locations.
            carry.release_round_resources();
        }
        self.push_downs = push_downs;
        self.carry = carry;

        match result {
            Ok(ReclusterRoundOutcome::Committed) => {
                self.committed_rounds += 1;
                // A job may run for a long time, so the segment zone map is
                // refreshed along the way, not only at the end.
                if self.committed_rounds % ZONE_MAP_REFRESH_ROUNDS == 0 {
                    self.refresh_segment_zone_map(ctx).await;
                    self.zone_map_rounds = self.committed_rounds;
                }
                Ok(ReclusterRoundOutcome::Committed)
            }
            Err(e) if is_retryable_conflict(&e) => Ok(ReclusterRoundOutcome::Conflict(e)),
            other => other,
        }
    }

    /// Runs this round only on nodes that can take it now. Every chosen node takes the
    /// same amount, so the local node receives the first task and a single batch never
    /// lands where it was not sized. A background round lowers its envelope to that
    /// amount and leaves out peers that did not answer; a statement round gets it as the
    /// per-node input limit and keeps silent peers at the local budget, as before.
    async fn place_round(&self, ctx: &Arc<QueryContext>) -> Result<(Option<usize>, usize)> {
        let cluster = ctx.get_cluster();
        let background = self.background_cluster_key_id.is_some();
        let settings = ctx.get_settings();
        if cluster.is_empty() {
            return Ok((None, 0));
        }
        let capacities = cluster.probe_capacities().await;
        let peers = cluster
            .nodes
            .iter()
            .filter(|node| node.id != cluster.local_id);
        let (local, candidates) = if background {
            // The unit already holds its grant; placement can only lower the envelope.
            let local = settings.get_max_query_memory_usage()?;
            let threads = settings.get_max_threads()?.max(1);
            let candidates = peers
                .map(|node| {
                    let capacity = capacities.get(&node.id).map_or(0, |peer| {
                        // A peer with fewer threads finishes the same input later.
                        let memory = (peer.maintenance_memory as u128
                            * peer.maintenance_threads.min(threads) as u128
                            / threads as u128) as u64;
                        if memory < MIN_TABLE_MAINTENANCE_GRANT_BYTES {
                            0
                        } else {
                            memory
                        }
                    });
                    (node.id.clone(), capacity)
                })
                .collect::<Vec<_>>();
            (local, candidates)
        } else {
            let max_memory = settings.get_max_memory_usage()? as usize;
            let block_size = settings.get_recluster_block_size()? as usize;
            let used = GLOBAL_MEM_STAT
                .get_memory_usage()
                .max(ctx.get_nodes_memory_usage());
            let local = recluster_node_budget(max_memory, block_size, used) as u64;
            if max_memory == 0 || local == 0 {
                // Planning reports a full coordinator; unlimited memory has nothing to place.
                return Ok((None, 0));
            }
            let candidates = peers
                .map(|node| {
                    let budget = capacities.get(&node.id).map_or(local, |peer| {
                        recluster_node_budget(max_memory, block_size, peer.memory_usage as usize)
                            as u64
                    });
                    (node.id.clone(), budget)
                })
                .collect::<Vec<_>>();
            (local, candidates)
        };
        let probed = cluster.nodes.len() - 1;
        record_placement("probe_answered", capacities.len() as u64);
        record_placement("probe_missed", (probed - capacities.len()) as u64);
        let (chosen, amount) = choose_nodes(local, candidates);
        let nodes = cluster
            .nodes
            .iter()
            .filter(|node| node.id == cluster.local_id || chosen.contains(&node.id))
            .cloned()
            .collect();
        ctx.set_cluster(Cluster::create(nodes, cluster.local_id.clone()));
        if background && amount < local {
            // get_settings() re-applies this unit's private session settings on every call.
            ctx.get_session_settings()
                .set_max_query_memory_usage(amount)?;
        }
        info!(event = "recluster.node_placement", background, probed,
            answered = capacities.len(), chosen = chosen.len(), local, amount;
            "Recluster round placed on the nodes that can take it");
        Ok(((!background).then_some(amount as usize), chosen.len()))
    }

    /// Cover the rounds committed since the last zone map refresh, then vacuum the
    /// table history once for the whole job.
    pub(crate) async fn finish(&self, ctx: &Arc<QueryContext>) {
        if self.committed_rounds > self.zone_map_rounds {
            self.refresh_segment_zone_map(ctx).await;
        }
        if self.committed_rounds > 0 {
            self.vacuum_table_history(ctx).await;
        }
    }

    /// Refresh the segment zone map on the snapshot the last round committed,
    /// subject to its start decision. Recluster is the only writer that builds
    /// it; every other commit carries the pointer along. Failures never fail
    /// the recluster.
    async fn refresh_segment_zone_map(&self, ctx: &Arc<QueryContext>) {
        let result = async {
            let settings = ctx.get_settings();
            if !settings.get_enable_segment_zone_map()? {
                return Ok(RefreshOutcome::Skipped);
            }
            // The round's on-finished hook evicted the table from the cache, so this
            // is the snapshot the round committed.
            ctx.clear_table_meta_timestamps_cache();
            let table = ctx
                .get_table(&self.plan.catalog, &self.plan.database, &self.plan.table)
                .await?;
            check_expected_table_id(table.get_id(), self.plan.expected_table_id)?;
            let fuse_table = FuseTable::try_from_table(table.as_ref())?;
            let threshold = settings.get_segment_zone_map_full_segment_threshold()?;
            let ctx = ctx.clone();
            fuse_table.refresh_segment_zone_map(ctx, threshold).await
        }
        .await;
        match result {
            Ok(RefreshOutcome::Skipped) => {}
            Ok(outcome) => {
                info!("recluster: segment zone map refresh finished: {outcome:?}");
                // The refresh committed a snapshot; the next round must not plan on
                // the cached table and pay a version-mismatch retry at commit.
                let evicted = ctx.evict_table_from_cache(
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

    async fn vacuum_table_history(&self, ctx: &Arc<QueryContext>) {
        if LicenseManagerSwitch::instance()
            .check_enterprise_enabled(ctx.get_license_key(), Vacuum)
            .is_err()
        {
            return;
        }

        let result = async {
            // Bypass the query-level cache. Automatic maintenance must verify the original
            // table ID again; user RECLUSTER statements keep their name-bound semantics.
            let table = ctx
                .get_catalog(&self.plan.catalog)
                .await?
                .get_table(&ctx.get_tenant(), &self.plan.database, &self.plan.table)
                .await?;
            check_expected_table_id(table.get_id(), self.plan.expected_table_id)?;
            let fuse_table = FuseTable::try_from_table(table.as_ref())?;
            // Transient tables retain their existing per-commit PurgeAllHistory behavior.
            if fuse_table.is_transient() {
                return Ok::<_, ErrorCode>(());
            }
            if is_auto_vacuum_enabled(ctx.as_ref(), fuse_table)? {
                fuse_table
                    .vacuum_table(ctx.clone(), &get_vacuum_handler(), true)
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
        ctx: &Arc<QueryContext>,
        push_downs: &mut Option<PushDownInfo>,
        linear_final_carry: &mut ReclusterFinalCarry,
        node_input_limit: Option<usize>,
    ) -> Result<ReclusterRoundOutcome> {
        ctx.clear_table_meta_timestamps_cache();
        let start = SystemTime::now();
        let settings = ctx.get_settings();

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
            ctx.evict_table_from_cache(catalog, database, table)?;
        }
        let mut tbl = ctx.get_table(catalog, database, table).await?;
        check_expected_table_id(tbl.get_id(), self.plan.expected_table_id)?;
        // Temporary tables are session-local, and their IDs are intentionally unsupported by
        // the segment-claim and lock catalog APIs.
        let claim_manager =
            (use_segment_claims && !tbl.is_temp()).then(CoordinationManager::instance);
        let background = self.background_cluster_key_id.is_some();
        let mut claim_retries = 0;
        let (parts, snapshot, claim_guard) = loop {
            // A fresh lookup (including after a claim race) can see a different key
            // than the one used to start this hook job's vector full pass.
            if self
                .background_cluster_key_id
                .is_some_and(|cluster_key_id| {
                    tbl.get_table_info().meta.cluster_key_id() != Some(cluster_key_id)
                })
            {
                return Ok(ReclusterRoundOutcome::NoParts);
            }
            check_maintenance_target(tbl.as_ref(), &self.plan.target)?;
            if tbl.cluster_key_meta().is_none() {
                return Err(ErrorCode::UnclusteredTable(format!(
                    "Unclustered table '{}.{}'",
                    database, table,
                )));
            }
            self.build_push_downs(ctx, push_downs, &tbl)?;

            let claimed_segments = if let Some(claim_manager) = &claim_manager {
                claim_manager
                    .claimed_segments(ctx.as_ref(), tbl.get_id())
                    .await?
            } else {
                HashSet::new()
            };
            let candidate = self
                .build_linear_candidate(
                    ctx,
                    tbl.as_ref(),
                    push_downs,
                    *limit,
                    linear_final_carry,
                    &claimed_segments,
                    node_input_limit,
                )
                .await?;
            let Some((parts, snapshot, segments)) = candidate else {
                if background && linear_final_carry.scan_incomplete() {
                    return Ok(ReclusterRoundOutcome::ScanProgress);
                }
                if background && linear_final_carry.skipped_claimed_ranges() {
                    // A manual FINAL may delegate claimed ranges; an automatic job
                    // must revisit them after claim owners fail or finish.
                    linear_final_carry.reset_candidates();
                    return Ok(ReclusterRoundOutcome::ClaimRetriesExhausted);
                }
                return Ok(ReclusterRoundOutcome::NoParts);
            };
            let Some(claim_manager) = &claim_manager else {
                break (parts, snapshot, None);
            };

            let claim = claim_manager
                .try_segment_claim(ctx.clone(), tbl.get_id(), segments)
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
            if background {
                linear_final_carry.reset_candidates();
            } else {
                linear_final_carry.reset();
            }
            let delay_ms = rand::thread_rng().gen_range(5..=20);
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;

            ctx.evict_table_from_cache(catalog, database, table)?;
            tbl = ctx.get_table(catalog, database, table).await?;
            check_expected_table_id(tbl.get_id(), self.plan.expected_table_id)?;
        };
        let mut physical_plan =
            self.build_linear_plan(ctx, tbl.as_ref(), parts, snapshot, claim_manager.is_some())?;
        physical_plan.adjust_plan_id(&mut 0);
        let mut build_res =
            build_query_pipeline_without_render_result_set(ctx, &physical_plan).await?;
        build_res.main_pipeline.add_lock_guard(claim_guard);
        {
            let ctx = ctx.clone();
            let catalog = self.plan.catalog.clone();
            let database = self.plan.database.clone();
            let table = self.plan.table.clone();
            build_res.main_pipeline.set_on_finished(always_callback(
                move |info: &ExecutionInfo| {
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

        let executor_settings = ExecutorSettings::try_create(ctx.clone())?;

        let mut pipelines = build_res.sources_pipelines;
        pipelines.push(build_res.main_pipeline);

        let complete_executor =
            PipelineCompleteExecutor::from_pipelines(pipelines, executor_settings)?;
        ctx.set_executor(complete_executor.get_inner())?;
        let execution_result = complete_executor.execute().await;

        // Make sure the executor and any pipeline-held claim start releasing before an error is
        // returned to the FINAL loop for another round. Claim release remains asynchronous, so a
        // retry may rarely observe this round's claim and skip those segments. This best-effort
        // window is acceptable: refresh and task planning normally outlast claim cleanup, and any
        // skipped work remains eligible for a later recluster.
        drop(complete_executor);

        execution_result?;
        if background {
            // Replacement segments may be inserted before the current scan position.
            // Revisit the latest head without maintaining an output-location lineage.
            linear_final_carry.reset_candidates();
        }
        Ok(ReclusterRoundOutcome::Committed)
    }

    async fn build_linear_candidate(
        &self,
        ctx: &Arc<QueryContext>,
        tbl: &dyn Table,
        push_downs: &mut Option<PushDownInfo>,
        limit: Option<usize>,
        linear_final_carry: &mut ReclusterFinalCarry,
        claimed_segments: &HashSet<String>,
        node_input_limit: Option<usize>,
    ) -> Result<Option<(ReclusterParts, Arc<TableSnapshot>, Vec<String>)>> {
        let fuse_table = FuseTable::try_from_table(tbl)?;
        // Preserve manual and legacy-table strategy selection. Background FINAL jobs
        // use the same table option without changing its meaning for other callers.
        let mode = if self.plan.is_final
            && fuse_table.get_option(FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER, 0u32) != 0
        {
            ReclusterMode::Aggressive
        } else {
            ReclusterMode::Conservative
        };
        let scan = if self.background_cluster_key_id.is_some() {
            ReclusterScan::YieldAfterRange(limit)
        } else {
            ReclusterScan::Statement(limit)
        };
        let Some((parts, snapshot)) = fuse_table
            .do_recluster(
                ctx.clone(),
                push_downs.clone(),
                scan,
                mode,
                linear_final_carry,
                claimed_segments,
                node_input_limit,
            )
            .await?
        else {
            return Ok(None);
        };
        if parts.is_empty() {
            return Ok(None);
        }

        let claimed_sources = parts
            .removed_segment_indexes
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
        Ok(Some((parts, snapshot, claimed_sources)))
    }

    fn build_linear_plan(
        &self,
        ctx: &Arc<QueryContext>,
        tbl: &dyn Table,
        parts: ReclusterParts,
        snapshot: Arc<TableSnapshot>,
        acquire_commit_lock: bool,
    ) -> Result<PhysicalPlan> {
        let table_meta_timestamps = ctx.get_table_meta_timestamps(tbl, Some(snapshot.clone()))?;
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
        let is_distributed = !ctx.get_cluster().is_empty() && placements > 1;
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
        ctx: &Arc<QueryContext>,
        push_downs: &mut Option<PushDownInfo>,
        tbl: &Arc<dyn Table>,
    ) -> Result<()> {
        if push_downs.is_none() {
            if let Some(expr) = &self.plan.selection {
                let settings = ctx.get_settings();
                let (mut bind_context, metadata) = bind_table(tbl.clone())?;
                let name_resolution_ctx = NameResolutionContext::try_from(settings.as_ref())?;
                let mut type_checker = TypeChecker::try_create(
                    &mut bind_context,
                    ctx.clone(),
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
                let inverted_filter =
                    check_function(None, "not", &[], vec![filter.clone()], &BUILTIN_FUNCTIONS)?;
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

/// Picks the peers that run a round with the local node. Every node takes the same
/// amount, the smallest capacity among them; of "local plus the k largest peers", the
/// set with the largest round total wins and a tie keeps fewer nodes.
fn choose_nodes(local: u64, mut peers: Vec<(String, u64)>) -> (Vec<String>, u64) {
    peers.sort_by_key(|peer| std::cmp::Reverse(peer.1));
    let (mut count, mut amount) = (0, local);
    for (index, (_, capacity)) in peers.iter().enumerate() {
        let candidate = local.min(*capacity);
        if candidate.saturating_mul(index as u64 + 2) > amount.saturating_mul(count as u64 + 1) {
            (count, amount) = (index + 1, candidate);
        }
    }
    peers.truncate(count);
    (peers.into_iter().map(|(id, _)| id).collect(), amount)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_choose_nodes_maximizes_the_round_total() {
        let peers = |list: &[(&str, u64)]| {
            list.iter()
                .map(|(id, gib)| (id.to_string(), gib << 30))
                .collect::<Vec<_>>()
        };
        let chosen = |list: &[&str], gib: u64| {
            let ids = list.iter().map(|id| id.to_string()).collect::<Vec<_>>();
            (ids, gib << 30)
        };
        // A peer at 49% memory still doubles the round, at its smaller grant.
        assert_eq!(
            choose_nodes(96 << 30, peers(&[("a", 78)])),
            chosen(&["a"], 78)
        );
        // Two nodes at 40 GiB do less than the local node alone.
        assert_eq!(choose_nodes(96 << 30, peers(&[("a", 40)])), chosen(&[], 96));
        // The busiest peer stays out when it would shrink everyone's share.
        assert_eq!(
            choose_nodes(96 << 30, peers(&[("a", 10), ("b", 96), ("c", 70)])),
            chosen(&["b", "c"], 70)
        );
        // A tie keeps fewer nodes.
        assert_eq!(
            choose_nodes(96 << 30, peers(&[("b", 96), ("c", 64)])),
            chosen(&["b"], 96)
        );
    }
}
