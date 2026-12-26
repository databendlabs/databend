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

use bytesize::ByteSize;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::CatchUnwindFuture;
use databend_common_base::runtime::MemoryMeter;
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
use databend_common_storages_fuse::operations::DistributedRangeReclusterPlan;
use databend_common_storages_fuse::operations::ReclusterFinalCarry;
use databend_common_storages_fuse::operations::ReclusterMode;
use databend_common_storages_fuse::operations::ReclusterRoundBudget;
use databend_common_storages_fuse::operations::ReclusterScan;
use databend_common_storages_fuse::operations::TtlDrop;
use databend_common_storages_fuse::operations::VectorFinalPlan;
use databend_common_storages_fuse::operations::is_auto_vacuum_enabled;
use databend_common_storages_fuse::operations::vector_final_plan;
use databend_common_storages_fuse::segment_zone_map::RefreshOutcome;
use databend_enterprise_features::vacuum::get_vacuum_handler;
use databend_storages_common_index::INVERTED_INDEX_MERGE_SCHEMA_MISMATCH;
use databend_storages_common_table_meta::meta::TableSnapshot;
use log::error;
use log::info;
use log::warn;
use rand::Rng;

use crate::clusters::ClusterHelper;
use crate::interpreters::Interpreter;
use crate::interpreters::InterpreterClusteringHistory;
use crate::interpreters::common::MaintenanceTtl;
use crate::interpreters::common::check_expected_table_id;
use crate::interpreters::common::check_maintenance_target;
use crate::interpreters::common::recluster_placement;
use crate::interpreters::common::recluster_placement::InputBackoff;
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
use crate::pipelines::processors::recluster_lineage::RECLUSTER_LINEAGE_FALLBACK;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;
use crate::sessions::TableContextTelemetry;

const MAX_SEGMENT_CLAIM_RETRIES: usize = 3;
/// Committed rounds between two segment zone map refreshes; the rounds after the
/// last refresh are covered once the job finishes.
const ZONE_MAP_REFRESH_ROUNDS: usize = 10;
/// Live status update cadence while a recluster round pipeline is executing.
const RECLUSTER_PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

fn is_index_merge_schema_mismatch_retry(err: &ErrorCode, allow_index_merge_fallback: bool) -> bool {
    allow_index_merge_fallback && err.message().contains(INVERTED_INDEX_MERGE_SCHEMA_MISMATCH)
}

fn is_lineage_fallback_retry(err: &ErrorCode, allow_lineage_fallback: bool) -> bool {
    allow_lineage_fallback && err.message().contains(RECLUSTER_LINEAGE_FALLBACK)
}

fn is_retryable_recluster_error(err: &ErrorCode, allow_lineage_fallback: bool) -> bool {
    matches!(
        err.code(),
        ErrorCode::LEASE_EXPIRED
            | ErrorCode::TABLE_ALREADY_LOCKED
            | ErrorCode::TABLE_VERSION_MISMATCHED
            | ErrorCode::UNRESOLVABLE_CONFLICT
    ) || err.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW)
        || is_lineage_fallback_retry(err, allow_lineage_fallback)
}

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
    /// The round failed on a path the job has now disabled, such as the inverted
    /// index merge or the lineage gather. The next round takes the fallback path.
    Fallback(ErrorCode),
}

enum ReclusterCandidate {
    Linear(ReclusterParts),
    DistributedRange(Box<DistributedRangeReclusterPlan>),
}

impl ReclusterRoundOutcome {
    fn stop_reason(&self) -> Option<&'static str> {
        match self {
            Self::Committed | Self::ScanProgress | Self::Conflict(_) | Self::Fallback(_) => None,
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
                    Ok(ReclusterRoundOutcome::Fallback(e)) => {
                        warn!(
                            event = "recluster.retry",
                            reason = "fallback",
                            round = rounds,
                            code = e.code(),
                            error :? = e;
                            "Recluster round failed and retries on the fallback path"
                        );
                    }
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
                        if !is_final {
                            break (Ok(()), "single_round_completed");
                        }
                    }
                }

                let elapsed_time = SystemTime::now().duration_since(start).unwrap_or_default();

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
            if result.is_ok() {
                job.emit(&ctx, &format!("done({stop_reason})"));
            }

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
    progress: ReclusterProgress,
    /// The table TTL, bound by the first round and kept for the whole job.
    ttl: Option<Option<MaintenanceTtl>>,
    rounds: usize,
    committed_rounds: usize,
    zone_map_rounds: usize,
    background_cluster_key_id: Option<u32>,
    input_backoff: InputBackoff,
    retained_full_pass_bytes: u64,
}

impl ReclusterJob {
    pub(crate) fn background(plan: ReclusterPlan, cluster_key_id: u32) -> Self {
        let mut job = Self::new(plan, true);
        job.background_cluster_key_id = Some(cluster_key_id);
        // A background unit reports no statement progress.
        job.progress = ReclusterProgress::new(false);
        job
    }

    pub(crate) fn set_target_name(&mut self, database: String, table: String) {
        self.plan.database = database;
        self.plan.table = table;
    }

    fn new(plan: ReclusterPlan, allow_segment_claims: bool) -> Self {
        let track_whole_table = plan.is_final && plan.selection.is_none() && plan.limit.is_none();
        Self {
            plan,
            allow_segment_claims,
            push_downs: None,
            carry: ReclusterFinalCarry::default(),
            progress: ReclusterProgress::new(track_whole_table),
            ttl: None,
            rounds: 0,
            committed_rounds: 0,
            zone_map_rounds: 0,
            background_cluster_key_id: None,
            input_backoff: InputBackoff::default(),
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

    /// Run one round: plan on the latest snapshot, rewrite, and commit. A retryable
    /// conflict is reported as [`ReclusterRoundOutcome::Conflict`] and keeps the
    /// job's progress.
    pub(crate) async fn run_round(
        &mut self,
        ctx: &Arc<QueryContext>,
    ) -> Result<ReclusterRoundOutcome> {
        if self.ttl.is_none() {
            self.ttl = Some(self.maintenance_ttl(ctx).await);
        }
        self.rounds += 1;
        let round = self.rounds;
        let mut push_downs = self.push_downs.take();
        let mut carry = std::mem::take(&mut self.carry);
        let mut progress = std::mem::replace(&mut self.progress, ReclusterProgress::new(false));
        let background = self.background_cluster_key_id.is_some();
        let mut attempted_bytes = 0;
        let run = self.execute_recluster(
            ctx,
            round,
            &mut push_downs,
            &mut carry,
            &mut progress,
            &mut attempted_bytes,
        );
        let result = if background {
            // Allocation failures during pipeline construction can unwind before
            // the executor is installed. Keep the vector scope and retry state.
            match CatchUnwindFuture::create(run).await {
                Ok(result) => result,
                Err(error) => Err(error.with_context("background recluster round panicked")),
            }
        } else {
            run.await
        };
        if background {
            if let Err(error) = &result {
                if !ctx.get_cluster().is_empty()
                    && error.code() == ErrorCode::NO_RESOURCES_AVAILABLE
                {
                    record_placement("rejected", 1);
                }
                self.input_backoff.on_error(error, attempted_bytes);
                // Keep the vector FINAL scope but revisit the latest snapshot
                // under the next grant, even if the commit response was lost.
                carry.reset_candidates();
            } else {
                carry.release_round_resources();
            }
        }
        self.push_downs = push_downs;
        self.carry = carry;
        self.progress = progress;

        match result {
            Ok(ReclusterRoundOutcome::Committed) => {
                self.committed_rounds += 1;
                self.emit(ctx, "round_done");
                // A job may run for a long time, so the segment zone map is
                // refreshed along the way, not only at the end.
                if self.committed_rounds % ZONE_MAP_REFRESH_ROUNDS == 0 {
                    self.emit(ctx, "refresh_zonemap");
                    self.refresh_segment_zone_map(ctx).await;
                    self.zone_map_rounds = self.committed_rounds;
                }
                Ok(ReclusterRoundOutcome::Committed)
            }
            Err(e) => {
                let allow_lineage_fallback = !self.carry.is_lineage_disabled();
                let schema_mismatch_fallback =
                    is_index_merge_schema_mismatch_retry(&e, !self.carry.is_index_merge_disabled());
                let lineage_fallback = is_lineage_fallback_retry(&e, allow_lineage_fallback);
                if schema_mismatch_fallback {
                    self.carry.disable_index_merge();
                }
                if lineage_fallback {
                    self.carry.disable_lineage_gather();
                }
                if schema_mismatch_fallback || lineage_fallback {
                    Ok(ReclusterRoundOutcome::Fallback(e))
                } else if is_retryable_recluster_error(&e, allow_lineage_fallback) {
                    Ok(ReclusterRoundOutcome::Conflict(e))
                } else {
                    Err(e)
                }
            }
            other => other,
        }
    }

    /// A statement FINAL plans range waves on the selected nodes when they are
    /// enabled. A background job keeps to linear rounds, whose input its grant bounds.
    fn uses_range(&self, ctx: &QueryContext) -> Result<bool> {
        let settings = ctx.get_settings();
        Ok(self.plan.is_final
            && self.background_cluster_key_id.is_none()
            && settings.get_enable_range_recluster()?
            && !settings.get_enable_recluster_multiway_merge()?)
    }

    fn emit(&self, ctx: &QueryContext, stage: &str) {
        self.progress
            .emit(ctx, stage, self.rounds, self.carry.scan_cursor(), None);
    }

    /// Cover the rounds committed since the last zone map refresh, then vacuum the
    /// table history once for the whole job.
    pub(crate) async fn finish(&self, ctx: &Arc<QueryContext>) {
        if self.committed_rounds > self.zone_map_rounds {
            self.emit(ctx, "refresh_zonemap");
            self.refresh_segment_zone_map(ctx).await;
        }
        if self.committed_rounds > 0 {
            self.emit(ctx, "vacuum");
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
                    .vacuum_table(ctx.clone(), get_vacuum_handler().as_ref(), true)
                    .await;
            }
            Ok::<_, ErrorCode>(())
        }
        .await;

        if let Err(error) = result {
            warn!("recluster: final table-history vacuum failed: {error}");
        }
    }

    async fn maintenance_ttl(&self, ctx: &Arc<QueryContext>) -> Option<MaintenanceTtl> {
        // Do not apply table-wide expiration to RECLUSTER WHERE.
        if self.plan.selection.is_some() {
            return None;
        }
        let ReclusterPlan {
            catalog,
            database,
            table,
            ..
        } = &self.plan;
        let tbl = ctx.get_table(catalog, database, table).await.ok()?;
        let ctx: Arc<dyn TableContext> = ctx.clone();
        MaintenanceTtl::bind(&ctx, &tbl)
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_recluster(
        &self,
        ctx: &Arc<QueryContext>,
        round: usize,
        push_downs: &mut Option<PushDownInfo>,
        linear_final_carry: &mut ReclusterFinalCarry,
        progress: &mut ReclusterProgress,
        attempted_bytes: &mut usize,
    ) -> Result<ReclusterRoundOutcome> {
        let background = self.background_cluster_key_id.is_some();
        let ttl = self.ttl.as_ref().and_then(Option::as_ref);
        ctx.clear_table_meta_timestamps_cache();
        ctx.clear_pending_round_error();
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
        progress.init_from_table(ctx, tbl.as_ref()).await;
        progress.emit(ctx, "plan", round, linear_final_carry.scan_cursor(), None);
        // Temporary tables are session-local, and their IDs are intentionally unsupported by
        // the segment-claim and lock catalog APIs.
        let claim_manager =
            (use_segment_claims && !tbl.is_temp()).then(CoordinationManager::instance);
        let mut claim_retries = 0;
        let budget =
            recluster_placement::plan_round(ctx, tbl.get_block_thresholds(), &self.input_backoff)
                .await?;
        let (parts, snapshot, claim_guard, round_ttl) = loop {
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
            // The round selects, plans and commits by the same TTL.
            let round_ttl = ttl.filter(|ttl| ttl.binding.validate(tbl.get_table_info()).is_ok());
            let candidate = self
                .build_linear_candidate(
                    ctx,
                    tbl.as_ref(),
                    push_downs,
                    *limit,
                    budget,
                    linear_final_carry,
                    &claimed_segments,
                    round_ttl.map(|ttl| ttl.drop.clone()),
                )
                .await;
            if let Err(error) = &candidate
                && self.input_backoff.exhausted(budget, error)
            {
                // This check only covers candidate planning. A rejected remote
                // reservation after placement remains transient and is retried.
                record_placement("oom_exhausted", 1);
                return Ok(ReclusterRoundOutcome::NoParts);
            }
            let Some((parts, snapshot, segments)) = candidate? else {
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
                break (parts, snapshot, None, round_ttl);
            };

            let claim = claim_manager
                .try_segment_claim(ctx.clone(), tbl.get_id(), segments)
                .await?;
            if claim.is_some() {
                break (parts, snapshot, claim, round_ttl);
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
        if background && let ReclusterCandidate::Linear(parts) = &parts {
            *attempted_bytes = parts.max_batch_bytes();
        }
        let distributed = budget.nodes > 1
            && match &parts {
                ReclusterCandidate::Linear(parts) => parts.executor_count() > 1,
                ReclusterCandidate::DistributedRange(_) => true,
            };
        progress.table_segments = snapshot.segments.len();
        let round_info = RoundProgressInfo::from_candidate(
            &parts,
            ctx.get_scan_progress_value().bytes as u64,
            ctx.get_write_progress_value().bytes as u64,
        );
        if !progress.track_whole_table && (round_info.rows > 0 || round_info.bytes > 0) {
            ctx.incr_total_scan_value(ProgressValues {
                rows: round_info.rows,
                bytes: round_info.bytes as usize,
            });
        }
        let is_range = round_info.is_range;
        let mut physical_plan = self.build_linear_plan(
            ctx,
            tbl.as_ref(),
            parts,
            snapshot,
            distributed,
            claim_manager.is_some(),
            linear_final_carry.is_index_merge_disabled(),
            linear_final_carry.is_lineage_disabled(),
            round_ttl,
        )?;
        physical_plan.adjust_plan_id(&mut 0);
        if (self.plan.is_final || round > 1) && distributed {
            ctx.next_exchange_generation();
        }
        let mut build_res =
            match build_query_pipeline_without_render_result_set(ctx, &physical_plan).await {
                Ok(res) => res,
                Err(err) => {
                    drop(claim_guard);
                    let will_retry = is_index_merge_schema_mismatch_retry(
                        &err,
                        !linear_final_carry.is_index_merge_disabled(),
                    ) || is_lineage_fallback_retry(
                        &err,
                        !linear_final_carry.is_lineage_disabled(),
                    ) || (self.plan.is_final
                        && is_retryable_recluster_error(
                            &err,
                            !linear_final_carry.is_lineage_disabled(),
                        ));
                    if will_retry && let Some(claim_manager) = &claim_manager {
                        claim_manager
                            .wait_query_segment_claims_released(ctx.as_ref(), tbl.get_id())
                            .await;
                    }
                    return Err(err);
                }
            };
        build_res.main_pipeline.add_lock_guard(claim_guard);
        {
            let ctx = ctx.clone();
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

        let executor_settings = ExecutorSettings::try_create(ctx.clone())?;

        let mut pipelines = build_res.sources_pipelines;
        pipelines.push(build_res.main_pipeline);

        let complete_executor =
            PipelineCompleteExecutor::from_pipelines(pipelines, executor_settings)?;
        let execution_result = match ctx.set_executor(complete_executor.get_inner()) {
            Ok(()) => {
                progress.emit_running(
                    ctx,
                    round,
                    &round_info,
                    linear_final_carry.scan_cursor(),
                    "",
                );
                let exec_fut = complete_executor.execute();
                tokio::pin!(exec_fut);
                let mut ticker = tokio::time::interval(RECLUSTER_PROGRESS_INTERVAL);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        res = &mut exec_fut => break res,
                        _ = ticker.tick() => {
                            let cur = ctx.get_status_info();
                            progress.emit_running(ctx, round, &round_info, linear_final_carry.scan_cursor(), &cur);
                        }
                    }
                }
            }
            Err(err) => Err(err),
        };

        // Make sure the executor and any pipeline-held claim start releasing before an error is
        // returned to the FINAL loop for another round, and wait for Meta to remove this query's
        // claim on retryable errors so the next round does not skip its own segments.
        drop(complete_executor);
        ctx.clear_pending_round_error();
        ctx.reset_remote_nodes_memory_usage();

        if let Err(err) = &execution_result {
            if is_range && err.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW) {
                linear_final_carry.mark_range_exhausted();
            }
            let will_retry = is_index_merge_schema_mismatch_retry(
                err,
                !linear_final_carry.is_index_merge_disabled(),
            ) || is_lineage_fallback_retry(
                err,
                !linear_final_carry.is_lineage_disabled(),
            ) || (self.plan.is_final
                && is_retryable_recluster_error(err, !linear_final_carry.is_lineage_disabled()));
            if will_retry && let Some(claim_manager) = &claim_manager {
                claim_manager
                    .wait_query_segment_claims_released(ctx.as_ref(), tbl.get_id())
                    .await;
            }
        }
        execution_result?;
        if background {
            // Replacement segments may be inserted before the current scan position.
            // Revisit the latest head without maintaining an output-location lineage.
            linear_final_carry.reset_candidates();
        }
        Ok(ReclusterRoundOutcome::Committed)
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_linear_candidate(
        &self,
        ctx: &Arc<QueryContext>,
        tbl: &dyn Table,
        push_downs: &mut Option<PushDownInfo>,
        limit: Option<usize>,
        budget: ReclusterRoundBudget,
        linear_final_carry: &mut ReclusterFinalCarry,
        claimed_segments: &HashSet<String>,
        ttl: Option<Arc<TtlDrop>>,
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
        let (candidate, snapshot, removed_segment_indexes) = if self.uses_range(ctx)?
            && let Some(plan) = fuse_table
                .plan_distributed_range_recluster(
                    ctx.clone(),
                    push_downs.clone(),
                    limit,
                    mode,
                    budget,
                    linear_final_carry,
                    claimed_segments,
                    ttl.clone(),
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
                    budget,
                    linear_final_carry,
                    claimed_segments,
                    ttl,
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

    #[allow(clippy::too_many_arguments)]
    fn build_linear_plan(
        &self,
        ctx: &Arc<QueryContext>,
        tbl: &dyn Table,
        candidate: ReclusterCandidate,
        snapshot: Arc<TableSnapshot>,
        is_distributed: bool,
        acquire_commit_lock: bool,
        disable_index_merge: bool,
        disable_lineage: bool,
        ttl: Option<&MaintenanceTtl>,
    ) -> Result<PhysicalPlan> {
        let table_meta_timestamps = ctx.get_table_meta_timestamps(tbl, Some(snapshot.clone()))?;
        let table_info = tbl.get_table_info().clone();
        let (
            mut input,
            remained_blocks,
            virtual_schemas,
            removed_segment_indexes,
            removed_segment_summary,
            deleted_rows,
        ) = match candidate {
            ReclusterCandidate::Linear(mut parts) => {
                if disable_index_merge {
                    for task in &mut parts.tasks {
                        task.inverted_index_sources.clear();
                    }
                }
                let plan = PhysicalPlan::new(Recluster {
                    tasks: parts.tasks,
                    task_batches: parts.task_batches,
                    table_meta_timestamps,
                    table_info: table_info.clone(),
                    ttl: ttl.map(|ttl| ttl.predicate.clone()),
                    disable_lineage,
                    meta: PhysicalPlanMeta::new("Recluster"),
                });
                (
                    plan,
                    parts.remained_blocks,
                    parts.virtual_schemas,
                    parts.removed_segment_indexes,
                    parts.removed_segment_summary,
                    parts.deleted_rows,
                )
            }
            ReclusterCandidate::DistributedRange(mut plan) => {
                if disable_index_merge {
                    for tight in &mut plan.tight_blocks_by_node {
                        tight.inverted_index_sources.clear();
                    }
                }
                let fuse = FuseTable::try_from_table(tbl)?;
                let schema = fuse.schema_with_stream();
                let stats_gen = fuse.get_cluster_stats_gen(
                    ctx.clone(),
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
                let ttl_filter = ttl
                    .filter(|_| plan.ttl_filter)
                    .map(|ttl| ttl.predicate.clone());
                let source = PhysicalPlan::new(ReclusterRangeSource {
                    meta: PhysicalPlanMeta::new("ReclusterRangeSource"),
                    source: Box::new(src_plan),
                    table_info: table_info.clone(),
                    level: plan.level,
                    split_keys: plan.split_keys.clone(),
                    num_buckets: plan.num_buckets,
                    output_schema: DataSchemaRefExt::create(stats_gen.out_fields),
                    ttl: ttl_filter.clone(),
                });
                let sink_input = if is_distributed {
                    PhysicalPlan::new(Exchange {
                        input: source,
                        kind: FragmentKind::GlobalShuffle,
                        keys: vec![],
                        allow_adjust_parallelism: false,
                        ignore_exchange: false,
                        meta: PhysicalPlanMeta::new("Exchange"),
                    })
                } else {
                    source
                };
                let node_ids = if is_distributed {
                    ctx.get_cluster()
                        .get_nodes()
                        .iter()
                        .map(|n| n.id.clone())
                        .collect()
                } else {
                    Vec::new()
                };
                let sink = PhysicalPlan::new(ReclusterRangeSink {
                    meta: PhysicalPlanMeta::new("ReclusterRangeSink"),
                    input: sink_input,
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
                    use_lineage_gather: plan.use_lineage_gather,
                    virtual_column_layout: plan.virtual_column_layout,
                    is_local: !is_distributed,
                    ttl: ttl_filter,
                });
                (
                    sink,
                    plan.remained_blocks,
                    plan.virtual_schemas,
                    plan.removed_segment_indexes,
                    plan.removed_segment_summary,
                    plan.deleted_rows,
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
                deleted_rows,
                acquire_commit_lock,
            }),
            meta: PhysicalPlanMeta::new("CommitSink"),
            expected_ttl: ttl.map(|ttl| ttl.binding.definition.clone()),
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
    is_lineage: bool,
    blocks: usize,
    rows: usize,
    bytes: u64,
    scan_base: u64,
    write_base: u64,
    started_at: Instant,
}

impl RoundProgressInfo {
    fn from_candidate(candidate: &ReclusterCandidate, scan_base: u64, write_base: u64) -> Self {
        let (is_range, is_lineage, blocks, rows, bytes) = match candidate {
            ReclusterCandidate::DistributedRange(p) => (
                true,
                p.use_lineage_gather,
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
                false,
                p.tasks.iter().map(|t| t.parts.len()).sum(),
                p.tasks.iter().map(|t| t.total_rows).sum(),
                p.tasks.iter().map(|t| t.total_bytes as u64).sum(),
            ),
        };
        Self {
            is_range,
            is_lineage,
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
            "commit"
        } else if self.blocks == 0 {
            "run(linear/repack)"
        } else {
            match (
                self.is_range,
                self.is_lineage,
                write_bytes > self.write_base,
            ) {
                (true, true, false) => "run(range/lineage)",
                (true, true, true) => "run(range/lineage_write)",
                (true, false, false) => "run(range/shuffle)",
                (true, false, true) => "run(range/sort_write)",
                (false, _, false) => "run(linear/scan_sort)",
                (false, _, true) => "run(linear/write)",
            }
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

    fn emit_running(
        &self,
        ctx: &QueryContext,
        round: usize,
        r: &RoundProgressInfo,
        seg_cursor: usize,
        cur_status: &str,
    ) {
        let write = ctx.get_write_progress_value().bytes as u64;
        self.emit(
            ctx,
            r.sub_stage(write, cur_status),
            round,
            seg_cursor,
            Some(r),
        );
    }

    fn emit(
        &self,
        ctx: &QueryContext,
        stage: &str,
        round: usize,
        seg_cursor: usize,
        r: Option<&RoundProgressInfo>,
    ) {
        let scan = ctx.get_scan_progress_value().bytes as u64;
        let write = ctx.get_write_progress_value().bytes as u64;
        let elapsed = self.start.elapsed();
        let is_done = stage.starts_with("done");
        let (done, target, rate_elapsed) = if self.track_whole_table && self.table_bytes > 0 {
            (scan.saturating_add(write) / 2, self.table_bytes, elapsed)
        } else if let Some(ri) = r {
            let rs = scan.saturating_sub(ri.scan_base).min(ri.bytes);
            let rw = write.saturating_sub(ri.write_base).min(ri.bytes);
            (rs.saturating_add(rw) / 2, ri.bytes, ri.started_at.elapsed())
        } else {
            (scan.saturating_add(write) / 2, 0, elapsed)
        };
        let fmt_b = |b: u64| ByteSize::b(b).display().iec().to_string();
        let mut parts = vec![format!("[FUSE-RECLUSTER] stage={stage} round={round}")];
        if !is_done && target > 0 {
            if done <= target {
                parts.push(format!(
                    "{:.1}% ({}/{})",
                    done as f64 * 100.0 / target as f64,
                    fmt_b(done),
                    fmt_b(target),
                ));
            } else {
                parts.push(format!("table={}", fmt_b(target)));
            }
        }
        if let Some(ri) = r
            && ri.blocks > 0
        {
            parts.push(format!("wave={}blks({})", ri.blocks, fmt_b(ri.bytes)));
        }
        if self.table_segments > 0 && !is_done {
            parts.push(format!(
                "segs={}/{}",
                seg_cursor.min(self.table_segments),
                self.table_segments
            ));
        }
        let mut tail = String::new();
        if scan > 0 || write > 0 {
            tail.push_str(&format!("scan={} write={} ", fmt_b(scan), fmt_b(write)));
            let secs = rate_elapsed.as_secs_f64();
            if secs >= 2.0 && done > 0 {
                let rate = done as f64 / secs;
                tail.push_str(&format!("{}/s ", fmt_b(rate as u64)));
                if !is_done && target > done && rate > 1.0 {
                    let eta = ((target - done) as f64 / rate).ceil() as u64;
                    tail.push_str(&format!(
                        "eta={} ",
                        humantime::format_duration(Duration::from_secs(eta))
                    ));
                }
            }
        }
        tail.push_str(&format!(
            "elapsed={}",
            humantime::format_duration(Duration::from_secs(elapsed.as_secs()))
        ));
        parts.push(tail);
        ctx.set_status_info(&parts.join(" | "));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_retryable_recluster_error_bounds_lineage_fallback() {
        let lineage_err = ErrorCode::Internal(format!(
            "{RECLUSTER_LINEAGE_FALLBACK}: recluster input run is not ordered"
        ));
        assert!(is_lineage_fallback_retry(&lineage_err, true));
        assert!(!is_lineage_fallback_retry(&lineage_err, false));
        assert!(is_retryable_recluster_error(&lineage_err, true));
        assert!(!is_retryable_recluster_error(&lineage_err, false));

        let overflow_err = ErrorCode::Internal(format!("{RECLUSTER_RANGE_BUCKET_OVERFLOW}: cap"));
        assert!(is_retryable_recluster_error(&overflow_err, false));
        assert!(is_retryable_recluster_error(
            &ErrorCode::TableVersionMismatched("conflict"),
            false,
        ));
        assert!(!is_retryable_recluster_error(
            &ErrorCode::Internal("other error"),
            true,
        ));
        let mismatch_err = ErrorCode::StorageOther(format!(
            "{INVERTED_INDEX_MERGE_SCHEMA_MISMATCH}: old.index has a schema that differs"
        ));
        assert!(is_index_merge_schema_mismatch_retry(&mismatch_err, true));
        assert!(!is_index_merge_schema_mismatch_retry(&mismatch_err, false));
        assert!(!is_index_merge_schema_mismatch_retry(
            &ErrorCode::StorageOther("transient io error"),
            true,
        ));
    }
}
