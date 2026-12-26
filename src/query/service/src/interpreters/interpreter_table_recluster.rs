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
use databend_common_base::runtime::MemorySnapshot;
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
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_metrics::storage::metrics_inc_segment_claim_conflicts;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::LockGuard;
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
use databend_common_storages_fuse::operations::TtlDrop;
use databend_common_storages_fuse::operations::VectorFinalPlan;
use databend_common_storages_fuse::operations::VectorReclusterBlock;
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
/// Committed FINAL rounds between two segment zone map refreshes; the rounds
/// after the last refresh are covered once the statement ends.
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
            let ttl = self.maintenance_ttl().await;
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
                let round_start = Instant::now();
                let res = self
                    .execute_recluster(
                        rounds,
                        &mut push_downs,
                        &mut linear_final_carry,
                        &mut progress,
                        ttl.as_ref(),
                    )
                    .await;
                let round_outcome = match &res {
                    Ok(outcome) => format!("{outcome:?}"),
                    Err(e) => format!("error({})", e.code()),
                };
                info!(
                    event = "recluster.round",
                    table = self.plan.table.as_str(),
                    is_final,
                    round = rounds,
                    committed_rounds,
                    outcome = round_outcome.as_str(),
                    round_elapsed :? = round_start.elapsed(),
                    elapsed :? = SystemTime::now().duration_since(start).unwrap_or_default(),
                    // The query on every node: what it holds now, and the most it has held.
                    nodes_memory = self.ctx.get_nodes_memory_usage(),
                    nodes_peak_memory :? = self.ctx.get_node_peek_memory_usage(),
                    memory_mib = MemorySnapshot::current().to_string(),
                    carry :? = linear_final_carry.footprint();
                    "Recluster round finished"
                );

                match res {
                    Ok(outcome) => {
                        // The full pass ends when only blocks it wrote remain.
                        if let Some(reason) = outcome.stop_reason() {
                            break (Ok(()), reason);
                        }
                        committed_rounds += 1;
                        progress.emit(
                            &ctx,
                            "round_done",
                            rounds,
                            linear_final_carry.scan_cursor(),
                            None,
                        );
                        // A FINAL recluster may run for a long time, so the segment
                        // zone map is refreshed along the way, not only at the end.
                        if committed_rounds % ZONE_MAP_REFRESH_ROUNDS == 0 {
                            progress.emit(
                                &ctx,
                                "refresh_zonemap",
                                rounds,
                                linear_final_carry.scan_cursor(),
                                None,
                            );
                            self.refresh_segment_zone_map().await;
                            zone_map_rounds = committed_rounds;
                        }
                        if !is_final {
                            break (Ok(()), "single_round_completed");
                        }
                    }
                    Err(e) => {
                        let allow_lineage_fallback = !linear_final_carry.is_lineage_disabled();
                        let schema_mismatch_fallback = is_index_merge_schema_mismatch_retry(
                            &e,
                            !linear_final_carry.is_index_merge_disabled(),
                        );
                        let lineage_fallback =
                            is_lineage_fallback_retry(&e, allow_lineage_fallback);
                        let retryable = schema_mismatch_fallback
                            || lineage_fallback
                            || (is_final
                                && is_retryable_recluster_error(&e, allow_lineage_fallback));
                        if schema_mismatch_fallback {
                            linear_final_carry.disable_index_merge();
                        }
                        if lineage_fallback {
                            linear_final_carry.disable_lineage_gather();
                        }
                        if retryable {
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
                progress.emit(
                    &ctx,
                    "refresh_zonemap",
                    rounds,
                    linear_final_carry.scan_cursor(),
                    None,
                );
                self.refresh_segment_zone_map().await;
            }
            if committed_rounds > 0 {
                progress.emit(
                    &ctx,
                    "vacuum",
                    rounds,
                    linear_final_carry.scan_cursor(),
                    None,
                );
                self.vacuum_table_history().await;
            }
            if result.is_ok() {
                progress.emit(
                    &ctx,
                    &format!("done({stop_reason})"),
                    rounds,
                    linear_final_carry.scan_cursor(),
                    None,
                );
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
                    .vacuum_table(self.ctx.clone(), get_vacuum_handler().as_ref(), true)
                    .await;
            }
            Ok::<_, ErrorCode>(())
        }
        .await;

        if let Err(error) = result {
            warn!("recluster: final table-history vacuum failed: {error}");
        }
    }

    async fn maintenance_ttl(&self) -> Option<MaintenanceTtl> {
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
        let tbl = self.ctx.get_table(catalog, database, table).await.ok()?;
        let ctx: Arc<dyn TableContext> = self.ctx.clone();
        MaintenanceTtl::bind(&ctx, &tbl)
    }

    async fn execute_recluster(
        &self,
        round: usize,
        push_downs: &mut Option<PushDownInfo>,
        linear_final_carry: &mut ReclusterFinalCarry,
        progress: &mut ReclusterProgress,
        ttl: Option<&MaintenanceTtl>,
    ) -> Result<ReclusterRoundOutcome> {
        self.ctx.clear_table_meta_timestamps_cache();
        self.ctx.clear_pending_round_error();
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
        progress.emit(
            &self.ctx,
            "plan",
            round,
            linear_final_carry.scan_cursor(),
            None,
        );
        // Temporary tables are session-local, and their IDs are intentionally unsupported by
        // the segment-claim and lock catalog APIs.
        let claim_manager =
            (use_segment_claims && !tbl.is_temp()).then(CoordinationManager::instance);
        let mut claim_retries = 0;
        let (parts, snapshot, claim_guards, round_ttl) = loop {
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
            // The round selects, plans and commits by the same TTL.
            let round_ttl = ttl.filter(|ttl| ttl.binding.validate(tbl.get_table_info()).is_ok());
            let candidate = self
                .build_linear_candidate(
                    tbl.as_ref(),
                    push_downs,
                    *limit,
                    linear_final_carry,
                    &claimed_segments,
                    round_ttl.map(|ttl| ttl.drop.clone()),
                )
                .await?;
            let Some((parts, snapshot, segments)) = candidate else {
                return Ok(ReclusterRoundOutcome::NoParts);
            };
            let Some(claim_manager) = &claim_manager else {
                break (parts, snapshot, Vec::new(), round_ttl);
            };

            if let Some(claims) =
                try_segment_claims(claim_manager, self.ctx.clone(), tbl.get_id(), segments).await?
            {
                break (parts, snapshot, claims, round_ttl);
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
        let mut physical_plan = self.build_linear_plan(
            tbl.as_ref(),
            parts,
            snapshot,
            claim_manager.is_some(),
            linear_final_carry.is_index_merge_disabled(),
            linear_final_carry.is_lineage_disabled(),
            round_ttl,
        )?;
        physical_plan.adjust_plan_id(&mut 0);
        if (self.plan.is_final || round > 1) && self.ctx.get_cluster().nodes.len() > 1 {
            self.ctx.next_exchange_generation();
        }
        let mut build_res =
            match build_query_pipeline_without_render_result_set(&self.ctx, &physical_plan).await {
                Ok(res) => res,
                Err(err) => {
                    drop(claim_guards);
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
                            .wait_query_segment_claims_released(self.ctx.as_ref(), tbl.get_id())
                            .await;
                    }
                    return Err(err);
                }
            };
        for claim_guard in claim_guards {
            build_res.main_pipeline.add_lock_guard(Some(claim_guard));
        }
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
        let execution_result = match self.ctx.set_executor(complete_executor.get_inner()) {
            Ok(()) => {
                progress.emit_running(
                    &self.ctx,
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
                            let cur = self.ctx.get_status_info();
                            progress.emit_running(&self.ctx, round, &round_info, linear_final_carry.scan_cursor(), &cur);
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
        self.ctx.clear_pending_round_error();
        self.ctx.reset_remote_nodes_memory_usage();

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
                    .wait_query_segment_claims_released(self.ctx.as_ref(), tbl.get_id())
                    .await;
            }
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
        let use_range = self.plan.is_final
            && self.ctx.get_settings().get_enable_range_recluster()?
            && !self
                .ctx
                .get_settings()
                .get_enable_recluster_multiway_merge()?;
        let (candidate, snapshot, removed_segment_indexes) = if use_range
            && let Some(plan) = fuse_table
                .plan_distributed_range_recluster(
                    self.ctx.clone(),
                    push_downs.clone(),
                    limit,
                    mode,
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
            let Some((parts, snapshot)) = fuse_table
                .do_recluster(
                    self.ctx.clone(),
                    push_downs.clone(),
                    limit,
                    mode,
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
        tbl: &dyn Table,
        candidate: ReclusterCandidate,
        snapshot: Arc<TableSnapshot>,
        acquire_commit_lock: bool,
        disable_index_merge: bool,
        disable_lineage: bool,
        ttl: Option<&MaintenanceTtl>,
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
            deleted_rows,
        ) = match candidate {
            ReclusterCandidate::Linear(mut parts) => {
                if disable_index_merge {
                    for task in &mut parts.tasks {
                        task.inverted_index_sources.clear();
                    }
                }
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
                    ttl: ttl.map(|ttl| ttl.predicate.clone()),
                    disable_lineage,
                    meta: PhysicalPlanMeta::new("Recluster"),
                });
                (
                    plan,
                    is_dist,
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
                let is_dist = self.ctx.get_cluster().nodes.len() > 1;
                let sink_input = if is_dist {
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
                let node_ids = if is_dist {
                    self.ctx
                        .get_cluster()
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
                    is_local: !is_dist,
                    ttl: ttl_filter,
                });
                (
                    sink,
                    is_dist,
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

/// Claims `segments` in claims of at most `MAX_SEGMENT_LOCATIONS_PER_CLAIM` locations each:
/// `None` when another query holds one of them, after releasing the claims taken.
async fn try_segment_claims(
    claim_manager: &CoordinationManager,
    ctx: Arc<QueryContext>,
    table_id: u64,
    segments: Vec<String>,
) -> Result<Option<Vec<Arc<LockGuard>>>> {
    let mut claims = Vec::with_capacity(segments.len().div_ceil(MAX_SEGMENT_LOCATIONS_PER_CLAIM));
    for chunk in segments.chunks(MAX_SEGMENT_LOCATIONS_PER_CLAIM) {
        match claim_manager
            .try_segment_claim(ctx.clone(), table_id, chunk.to_vec())
            .await?
        {
            Some(claim) => claims.push(claim),
            // Dropping the claims taken releases them.
            None => return Ok(None),
        }
    }
    Ok(Some(claims))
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
