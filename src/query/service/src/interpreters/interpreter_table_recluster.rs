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
use databend_common_catalog::plan::BlockMetaOptions;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::ReclusterInfoSideCar;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContextCachePolicy;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRefExt;
use databend_common_license::license::Feature::Vacuum;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::always_callback;
use databend_common_sql::MetadataRef;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::TypeChecker;
use databend_common_sql::bind_table;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::ReclusterPlan;
use databend_common_storages_fuse::FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::RECLUSTER_LINEAGE_FALLBACK;
use databend_common_storages_fuse::operations::RECLUSTER_RANGE_BUCKET_OVERFLOW;
use databend_common_storages_fuse::operations::ReclusterCarry;
use databend_common_storages_fuse::operations::ReclusterMode;
use databend_common_storages_fuse::operations::ReclusterRoundPlan;
use databend_common_storages_fuse::operations::TtlDrop;
use databend_common_storages_fuse::operations::VectorFinalPlan;
use databend_common_storages_fuse::operations::VectorReclusterBlock;
use databend_common_storages_fuse::operations::fits_vector_global;
use databend_common_storages_fuse::operations::vector_final_plan;
use databend_common_storages_fuse::segment_zone_map::RefreshOutcome;
use databend_enterprise_features::vacuum::VacuumMode;
use databend_enterprise_features::vacuum::get_vacuum_handler;
use databend_storages_common_index::INVERTED_INDEX_MERGE_SCHEMA_MISMATCH;
use log::error;
use log::info;
use log::warn;

use crate::clusters::ClusterHelper;
use crate::interpreters::Interpreter;
use crate::interpreters::InterpreterClusteringHistory;
use crate::interpreters::common::MaintenanceStatus;
use crate::interpreters::common::MaintenanceTtl;
use crate::interpreters::common::check_maintenance_target;
use crate::interpreters::common::segment_claim::MAX_SEGMENT_CLAIM_RETRIES;
use crate::interpreters::common::segment_claim::SegmentClaimCoordinator;
use crate::interpreters::common::segment_claim::sleep_claim_backoff;
use crate::interpreters::common::table_maintenance::verify_pinned_table;
use crate::interpreters::hook::vacuum_hook::hook_clear_m_cte_temp_table;
use crate::interpreters::hook::vacuum_hook::hook_disk_temp_dir;
use crate::interpreters::hook::vacuum_hook::hook_vacuum_temp_files;
use crate::physical_plans::CommitSink;
use crate::physical_plans::CommitType;
use crate::physical_plans::Exchange;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanMeta;
use crate::physical_plans::Recluster;
use crate::physical_plans::ReclusterRangeSink;
use crate::physical_plans::ReclusterRangeSource;
use crate::physical_plans::ReclusterTaskLayout;
use crate::pipelines::PipelineBuildResult;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelineCompleteExecutor;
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

const ZONE_MAP_REFRESH_ROUNDS: usize = 10;
const RECLUSTER_PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

fn is_index_merge_schema_mismatch_retry(err: &ErrorCode, allow_index_merge_fallback: bool) -> bool {
    allow_index_merge_fallback && err.message().contains(INVERTED_INDEX_MERGE_SCHEMA_MISMATCH)
}

fn is_lineage_fallback_retry(err: &ErrorCode, allow_lineage_fallback: bool) -> bool {
    allow_lineage_fallback && err.message().contains(RECLUSTER_LINEAGE_FALLBACK)
}

fn is_range_overflow_retry(err: &ErrorCode, allow_range_shrink: bool) -> bool {
    allow_range_shrink && err.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW)
}

fn is_retryable_recluster_error(
    err: &ErrorCode,
    allow_lineage_fallback: bool,
    allow_range_shrink: bool,
) -> bool {
    matches!(
        err.code(),
        ErrorCode::LEASE_EXPIRED
            | ErrorCode::TABLE_ALREADY_LOCKED
            | ErrorCode::TABLE_VERSION_MISMATCHED
            | ErrorCode::UNRESOLVABLE_CONFLICT
    ) || is_lineage_fallback_retry(err, allow_lineage_fallback)
        || is_range_overflow_retry(err, allow_range_shrink)
}

#[derive(Debug, PartialEq, Eq)]
enum ReclusterRoundOutcome {
    Committed,
    NoParts,
    ClaimRetriesExhausted,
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
            self.run_recluster().await?;
            Ok(PipelineBuildResult::create())
        })
    }
}

impl ReclusterTableInterpreter {
    /// Runs recluster rounds and returns the resulting stage status.
    #[async_backtrace::framed]
    pub(crate) fn run_recluster(
        &self,
    ) -> futures::future::BoxFuture<'_, Result<MaintenanceStatus>> {
        Box::pin(async move {
            let ctx = self.ctx.clone();
            let recluster_timeout_secs = ctx.get_settings().get_recluster_timeout_secs()?;

            let mut rounds = 0;
            let mut push_downs = None;
            let mut carry = ReclusterCarry::default();
            let start = SystemTime::now();
            let timeout = Duration::from_secs(recluster_timeout_secs);
            let is_final = self.plan.is_final;
            let ttl = self.maintenance_ttl().await;

            let vector_plan = self.init_vector_final_carry(&mut carry).await?;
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
                    break (Ok(()), "vector rows not mixed below full pass threshold");
                }

                rounds += 1;
                let res = self
                    .execute_recluster(
                        rounds,
                        &mut push_downs,
                        &mut carry,
                        &mut progress,
                        ttl.as_ref(),
                    )
                    .await;

                match res {
                    Ok(outcome) => {
                        if let Some(reason) = outcome.stop_reason() {
                            break (Ok(()), reason);
                        }
                        committed_rounds += 1;
                        carry.on_round_committed();
                        progress.emit(&ctx, "round_done", rounds, carry.scan_cursor(), None);
                        if committed_rounds % ZONE_MAP_REFRESH_ROUNDS == 0 {
                            progress.emit(
                                &ctx,
                                "refresh_zonemap",
                                rounds,
                                carry.scan_cursor(),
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
                        let allow_lineage_fallback = !carry.is_lineage_disabled();
                        let allow_range_shrink = carry.can_shrink_range_wave();
                        let schema_mismatch_fallback = is_index_merge_schema_mismatch_retry(
                            &e,
                            !carry.is_index_merge_disabled(),
                        );
                        let lineage_fallback =
                            is_lineage_fallback_retry(&e, allow_lineage_fallback);
                        let range_overflow = is_range_overflow_retry(&e, allow_range_shrink);
                        let retryable = schema_mismatch_fallback
                            || lineage_fallback
                            || range_overflow
                            || (is_final
                                && is_retryable_recluster_error(
                                    &e,
                                    allow_lineage_fallback,
                                    allow_range_shrink,
                                ));
                        if schema_mismatch_fallback {
                            carry.disable_index_merge();
                        }
                        if lineage_fallback {
                            carry.disable_lineage_gather();
                        }
                        if range_overflow {
                            carry.shrink_range_wave();
                        }
                        if retryable {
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
                progress.emit(&ctx, "refresh_zonemap", rounds, carry.scan_cursor(), None);
                self.refresh_segment_zone_map().await;
            }
            if committed_rounds > 0 {
                progress.emit(&ctx, "vacuum", rounds, carry.scan_cursor(), None);
                self.vacuum_table_history().await;
            }
            if result.is_ok() {
                progress.emit(
                    &ctx,
                    &format!("done({stop_reason})"),
                    rounds,
                    carry.scan_cursor(),
                    None,
                );
            }

            result?;
            Ok(if committed_rounds > 0 {
                MaintenanceStatus::Done
            } else if stop_reason == "claim_retries_exhausted" {
                MaintenanceStatus::SkippedBusy
            } else {
                MaintenanceStatus::Clean
            })
        })
    }

    async fn init_vector_final_carry(&self, carry: &mut ReclusterCarry) -> Result<VectorFinalPlan> {
        if self.plan.is_final && self.plan.limit != Some(0) && self.plan.selection.is_none() {
            match self.vector_recluster_blocks().await {
                Ok(Some(blocks)) => {
                    let plan = vector_final_plan(&blocks);
                    if plan == VectorFinalPlan::FullPass {
                        let ctx: Arc<dyn TableContext> = self.ctx.clone();
                        if fits_vector_global(&ctx, &blocks)? {
                            carry.enable_vector_global();
                        }
                        let blocks: HashSet<String> =
                            blocks.into_iter().map(|block| block.location).collect();
                        info!(
                            event = "recluster.vector_full_pass",
                            blocks = blocks.len();
                            "Recluster starts the vector full pass"
                        );
                        carry.start_vector_full_pass(blocks);
                    }
                    Ok(plan)
                }
                Ok(None) => Ok(VectorFinalPlan::Rounds),
                Err(e) => Err(e.with_context("failed to execute")),
            }
        } else {
            Ok(VectorFinalPlan::Rounds)
        }
    }

    /// Plans round 1 without acquiring segment locks or mutating state, returning the
    /// formatted physical plan and table metadata for `EXPLAIN`.
    pub async fn explain_physical_plan(&self) -> Result<Option<(PhysicalPlan, MetadataRef)>> {
        let ReclusterPlan {
            catalog,
            database,
            table,
            limit,
            ..
        } = &self.plan;
        let mut carry = ReclusterCarry::default();
        if self.init_vector_final_carry(&mut carry).await? == VectorFinalPlan::Skip {
            return Ok(None);
        }
        let tbl = self.ctx.get_table(catalog, database, table).await?;
        verify_pinned_table(
            &self.ctx,
            catalog,
            database,
            tbl.as_ref(),
            self.plan.pinned_target.get(),
        )
        .await?;
        check_maintenance_target(tbl.as_ref(), &self.plan.target)?;
        if tbl.cluster_key_meta().is_none() {
            return Err(ErrorCode::UnclusteredTable(format!(
                "Unclustered table '{}.{}'",
                database, table,
            )));
        }
        let mut push_downs = None;
        self.build_push_downs(&mut push_downs, &tbl)?;
        let ttl = self.maintenance_ttl().await;
        let round_ttl = ttl
            .as_ref()
            .filter(|ttl| ttl.binding.validate(tbl.get_table_info()).is_ok());
        let Some((round_plan, _)) = self
            .plan_round(
                tbl.as_ref(),
                &push_downs,
                *limit,
                &mut carry,
                &HashSet::new(),
                round_ttl.map(|ttl| ttl.drop.clone()),
            )
            .await?
        else {
            return Ok(None);
        };
        let mut physical_plan =
            self.build_physical_plan(tbl.as_ref(), round_plan, false, false, round_ttl)?;
        physical_plan.adjust_plan_id(&mut 0);
        let (_, metadata) = bind_table(tbl)?;
        Ok(Some((physical_plan, metadata)))
    }

    async fn vector_recluster_blocks(&self) -> Result<Option<Vec<VectorReclusterBlock>>> {
        let ReclusterPlan {
            catalog,
            database,
            table,
            ..
        } = &self.plan;
        self.ctx.evict_table_from_cache(catalog, database, table)?;
        let tbl = self.ctx.get_table(catalog, database, table).await?;
        verify_pinned_table(
            &self.ctx,
            catalog,
            database,
            tbl.as_ref(),
            self.plan.pinned_target.get(),
        )
        .await?;
        let Ok(fuse_table) = FuseTable::try_from_table(tbl.as_ref()) else {
            return Ok(None);
        };
        fuse_table.vector_recluster_blocks(self.ctx.clone()).await
    }

    async fn refresh_segment_zone_map(&self) {
        let result = async {
            let settings = self.ctx.get_settings();
            if !settings.get_enable_segment_zone_map()? {
                return Ok(RefreshOutcome::Skipped);
            }
            self.ctx.clear_table_meta_timestamps_cache();
            let table = self
                .ctx
                .get_table(&self.plan.catalog, &self.plan.database, &self.plan.table)
                .await?;
            verify_pinned_table(
                &self.ctx,
                &self.plan.catalog,
                &self.plan.database,
                table.as_ref(),
                self.plan.pinned_target.get(),
            )
            .await?;
            let fuse_table = FuseTable::try_from_table(table.as_ref())?;
            let threshold = settings.get_segment_zone_map_full_segment_threshold()?;
            fuse_table
                .refresh_segment_zone_map(self.ctx.clone(), threshold)
                .await
        }
        .await;
        match result {
            Ok(RefreshOutcome::Skipped) => {}
            Ok(outcome) => {
                info!("recluster: segment zone map refresh finished: {outcome:?}");
                if let Err(e) = self.ctx.evict_table_from_cache(
                    &self.plan.catalog,
                    &self.plan.database,
                    &self.plan.table,
                ) {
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
            verify_pinned_table(
                &self.ctx,
                &self.plan.catalog,
                &self.plan.database,
                table.as_ref(),
                self.plan.pinned_target.get(),
            )
            .await?;
            let fuse_table = FuseTable::try_from_table(table.as_ref())?;
            if fuse_table.is_transient() {
                return Ok::<_, ErrorCode>(());
            }
            if fuse_table.may_auto_vacuum(self.ctx.as_ref())? {
                fuse_table
                    .vacuum_table(
                        self.ctx.clone(),
                        get_vacuum_handler().as_ref(),
                        VacuumMode::Automatic,
                    )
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
        carry: &mut ReclusterCarry,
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
        let use_segment_claims = self.allow_segment_claims && settings.get_enable_table_lock()?;
        if use_segment_claims {
            self.ctx.evict_table_from_cache(catalog, database, table)?;
        }
        let mut tbl = self.ctx.get_table(catalog, database, table).await?;
        verify_pinned_table(
            &self.ctx,
            catalog,
            database,
            tbl.as_ref(),
            self.plan.pinned_target.get(),
        )
        .await?;
        progress.init_from_table(&self.ctx, tbl.as_ref()).await;
        progress.emit(&self.ctx, "plan", round, carry.scan_cursor(), None);
        let claims =
            SegmentClaimCoordinator::new(&self.ctx, self.allow_segment_claims, tbl.is_temp())?;
        let mut claim_retries = 0;
        let (round_plan, claim_guards, round_ttl) = loop {
            check_maintenance_target(tbl.as_ref(), &self.plan.target)?;
            if tbl.cluster_key_meta().is_none() {
                return Err(ErrorCode::UnclusteredTable(format!(
                    "Unclustered table '{}.{}'",
                    database, table,
                )));
            }
            self.build_push_downs(push_downs, &tbl)?;

            let claimed_segments = claims
                .claimed_segments(self.ctx.as_ref(), tbl.get_id())
                .await?;
            let round_ttl = ttl.filter(|ttl| ttl.binding.validate(tbl.get_table_info()).is_ok());
            let Some((round_plan, segments)) = self
                .plan_round(
                    tbl.as_ref(),
                    push_downs,
                    *limit,
                    carry,
                    &claimed_segments,
                    round_ttl.map(|ttl| ttl.drop.clone()),
                )
                .await?
            else {
                if !claimed_segments.is_empty()
                    && self
                        .plan_round(
                            tbl.as_ref(),
                            push_downs,
                            *limit,
                            &mut carry.clone_for_probe(),
                            &HashSet::new(),
                            round_ttl.map(|ttl| ttl.drop.clone()),
                        )
                        .await?
                        .is_some()
                {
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
                    carry.reset();
                    sleep_claim_backoff().await;
                    self.ctx.evict_table_from_cache(catalog, database, table)?;
                    tbl = self.ctx.get_table(catalog, database, table).await?;
                    verify_pinned_table(
                        &self.ctx,
                        catalog,
                        database,
                        tbl.as_ref(),
                        self.plan.pinned_target.get(),
                    )
                    .await?;
                    continue;
                }
                return Ok(ReclusterRoundOutcome::NoParts);
            };
            let guards = claims
                .try_claim_all(self.ctx.clone(), tbl.get_id(), segments)
                .await?;
            if let Some(guards) = guards {
                break (round_plan, guards, round_ttl);
            }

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

            carry.reset();
            sleep_claim_backoff().await;

            self.ctx.evict_table_from_cache(catalog, database, table)?;
            tbl = self.ctx.get_table(catalog, database, table).await?;
            verify_pinned_table(
                &self.ctx,
                catalog,
                database,
                tbl.as_ref(),
                self.plan.pinned_target.get(),
            )
            .await?;
        };
        progress.table_segments = round_plan.commit_meta().snapshot.segments.len();
        let round_info = RoundProgressInfo::from_round_plan(
            &round_plan,
            self.ctx.get_scan_progress_value().bytes as u64,
            self.ctx.get_write_progress_value().bytes as u64,
        );
        if !progress.track_whole_table && (round_info.rows > 0 || round_info.bytes > 0) {
            self.ctx.incr_total_scan_value(ProgressValues {
                rows: round_info.rows,
                bytes: round_info.bytes as usize,
            });
        }
        let mut physical_plan = self.build_physical_plan(
            tbl.as_ref(),
            round_plan,
            claims.is_enabled(),
            carry.is_index_merge_disabled(),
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
                    let will_retry =
                        is_index_merge_schema_mismatch_retry(
                            &err,
                            !carry.is_index_merge_disabled(),
                        ) || is_lineage_fallback_retry(&err, !carry.is_lineage_disabled())
                            || is_range_overflow_retry(&err, carry.can_shrink_range_wave())
                            || (self.plan.is_final
                                && is_retryable_recluster_error(
                                    &err,
                                    !carry.is_lineage_disabled(),
                                    carry.can_shrink_range_wave(),
                                ));
                    if will_retry {
                        claims.wait_released(self.ctx.as_ref(), tbl.get_id()).await;
                    }
                    return Err(err);
                }
            };
        for guard in claim_guards {
            build_res.main_pipeline.add_lock_guard(Some(guard));
        }
        {
            let ctx = self.ctx.clone();
            let catalog = self.plan.catalog.clone();
            let database = self.plan.database.clone();
            let table = self.plan.table.clone();
            build_res.main_pipeline.set_on_finished(always_callback(
                move |info: &ExecutionInfo| {
                    ctx.evict_table_from_cache(&catalog, &database, &table)?;
                    ctx.unload_spill_meta();
                    hook_clear_m_cte_temp_table(&ctx)?;
                    hook_vacuum_temp_files(&ctx)?;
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
                progress.emit_running(&self.ctx, round, &round_info, carry.scan_cursor(), "");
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
                            progress.emit_running(&self.ctx, round, &round_info, carry.scan_cursor(), &cur);
                        }
                    }
                }
            }
            Err(err) => Err(err),
        };

        drop(complete_executor);
        self.ctx.clear_pending_round_error();
        self.ctx.reset_remote_nodes_memory_usage();

        if let Err(err) = &execution_result {
            let will_retry =
                is_index_merge_schema_mismatch_retry(err, !carry.is_index_merge_disabled())
                    || is_lineage_fallback_retry(err, !carry.is_lineage_disabled())
                    || is_range_overflow_retry(err, carry.can_shrink_range_wave())
                    || (self.plan.is_final
                        && is_retryable_recluster_error(
                            err,
                            !carry.is_lineage_disabled(),
                            carry.can_shrink_range_wave(),
                        ));
            if will_retry {
                claims.wait_released(self.ctx.as_ref(), tbl.get_id()).await;
            }
        }
        execution_result?;
        Ok(ReclusterRoundOutcome::Committed)
    }

    async fn plan_round(
        &self,
        tbl: &dyn Table,
        push_downs: &Option<PushDownInfo>,
        limit: Option<usize>,
        carry: &mut ReclusterCarry,
        claimed_segments: &HashSet<String>,
        ttl: Option<Arc<TtlDrop>>,
    ) -> Result<Option<(ReclusterRoundPlan, Vec<String>)>> {
        let fuse_table = FuseTable::try_from_table(tbl)?;
        let mode = if self.plan.is_final
            && fuse_table.get_option(FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER, 0u32) != 0
        {
            ReclusterMode::Aggressive
        } else {
            ReclusterMode::Conservative
        };
        let Some(round_plan) = fuse_table
            .plan_recluster(
                self.ctx.clone(),
                push_downs.clone(),
                limit,
                mode,
                carry,
                claimed_segments,
                ttl,
            )
            .await?
        else {
            return Ok(None);
        };
        let commit = round_plan.commit_meta();
        let claimed_sources = commit
            .removed_segment_indexes
            .iter()
            .map(|index| {
                commit
                    .snapshot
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
        Ok(Some((round_plan, claimed_sources)))
    }

    fn build_physical_plan(
        &self,
        tbl: &dyn Table,
        round_plan: ReclusterRoundPlan,
        acquire_commit_lock: bool,
        disable_index_merge: bool,
        ttl: Option<&MaintenanceTtl>,
    ) -> Result<PhysicalPlan> {
        let snapshot = round_plan.commit_meta().snapshot.clone();
        let table_meta_timestamps = self
            .ctx
            .get_table_meta_timestamps(tbl, Some(snapshot.clone()))?;
        let table_info = tbl.get_table_info().clone();
        let index_merge_setting = self
            .ctx
            .get_settings()
            .get_enable_recluster_inverted_index_merge()?;

        let (mut input, is_distributed, commit) = match round_plan {
            ReclusterRoundPlan::Range(mut plan) => {
                if disable_index_merge {
                    for tight in &mut plan.tight_blocks_by_node {
                        tight.inverted_index_sources.clear();
                    }
                }
                if plan.is_metadata_only() {
                    let empty = PhysicalPlan::new(Recluster {
                        meta: PhysicalPlanMeta::new("Recluster"),
                        layout: ReclusterTaskLayout::MetadataOnly,
                        tasks: Vec::new(),
                        table_info: table_info.clone(),
                        table_meta_timestamps,
                        removed_segments: plan.commit.removed_segment_indexes.len(),
                        retained_blocks: plan.commit.remained_blocks.len(),
                        ttl: None,
                    });
                    (empty, false, plan.commit)
                } else {
                    let fuse = FuseTable::try_from_table(tbl)?;
                    let schema = fuse.schema_with_stream();
                    let stats_gen = fuse.get_cluster_stats_gen(
                        self.ctx.clone(),
                        plan.level + 1,
                        fuse.get_block_thresholds(),
                        DataSchema::from(schema.clone()).into(),
                    )?;
                    let total_phase_a_blocks = plan.parts.len();
                    let total_phase_a_rows =
                        ReclusterRangeSource::count_partition_rows(&plan.parts);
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
                        total_phase_a_blocks,
                        total_phase_a_rows,
                        output_schema: DataSchemaRefExt::create(stats_gen.out_fields),
                        fallback_global_sort: plan.fallback_global_sort,
                        ttl: ttl_filter.clone(),
                    });
                    let is_dist = !plan.is_local && self.ctx.get_cluster().nodes.len() > 1;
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
                    let commit = plan.commit;
                    let effective_index_merge =
                        plan.index_merge && !disable_index_merge && index_merge_setting;
                    let sink = PhysicalPlan::new(ReclusterRangeSink {
                        meta: PhysicalPlanMeta::new("ReclusterRangeSink"),
                        input: sink_input,
                        table_info: table_info.clone(),
                        table_meta_timestamps,
                        level: plan.level,
                        input_blocks: plan.input_blocks,
                        total_rows: plan.total_rows,
                        total_bytes: plan.total_bytes,
                        total_compressed: plan.total_compressed,
                        split_keys: plan.split_keys,
                        buckets_per_node: plan.buckets_per_node,
                        node_ids,
                        tight_blocks_by_node: plan.tight_blocks_by_node,
                        use_lineage_gather: plan.use_lineage_gather,
                        lineage_mode: plan.lineage_mode,
                        index_merge: effective_index_merge,
                        fallback_global_sort: plan.fallback_global_sort,
                        virtual_column_layout: commit.virtual_column_layout.clone(),
                        is_local: !is_dist,
                        removed_segments: commit.removed_segment_indexes.len(),
                        retained_blocks: commit.remained_blocks.len(),
                        ttl: ttl_filter,
                    });
                    (sink, is_dist, commit)
                }
            }
            ReclusterRoundPlan::Hilbert(plan) => {
                let is_dist = !self.ctx.get_cluster().is_empty() && plan.tasks.len() > 1;
                let layout = if plan.tasks.is_empty() {
                    ReclusterTaskLayout::MetadataOnly
                } else {
                    ReclusterTaskLayout::Hilbert
                };
                let node = PhysicalPlan::new(Recluster {
                    meta: PhysicalPlanMeta::new("Recluster"),
                    layout,
                    tasks: plan.tasks,
                    table_info: table_info.clone(),
                    table_meta_timestamps,
                    removed_segments: plan.commit.removed_segment_indexes.len(),
                    retained_blocks: plan.commit.remained_blocks.len(),
                    ttl: ttl.map(|ttl| ttl.predicate.clone()),
                });
                (node, is_dist, plan.commit)
            }
            ReclusterRoundPlan::Vector(plan) => {
                let is_dist = !self.ctx.get_cluster().is_empty() && plan.tasks.len() > 1;
                let layout = if plan.tasks.is_empty() {
                    ReclusterTaskLayout::MetadataOnly
                } else {
                    ReclusterTaskLayout::Vector
                };
                let node = PhysicalPlan::new(Recluster {
                    meta: PhysicalPlanMeta::new("Recluster"),
                    layout,
                    tasks: plan.tasks,
                    table_info: table_info.clone(),
                    table_meta_timestamps,
                    removed_segments: plan.commit.removed_segment_indexes.len(),
                    retained_blocks: plan.commit.remained_blocks.len(),
                    ttl: ttl.map(|ttl| ttl.predicate.clone()),
                });
                (node, is_dist, plan.commit)
            }
        };

        if is_distributed {
            input = Exchange::merge(input);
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
                merged_blocks: commit.remained_blocks,
                virtual_schemas: commit.virtual_schemas,
                removed_segment_indexes: commit.removed_segment_indexes,
                removed_statistics: commit.removed_segment_summary,
                deleted_rows: commit.deleted_rows,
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
        if push_downs.is_none()
            && let Some(expr) = &self.plan.selection
        {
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
            *push_downs =
                Some(crate::interpreters::common::table_maintenance::scalar_to_push_down(&scalar)?);
        }
        Ok(())
    }
}

struct RoundProgressInfo {
    layout: &'static str,
    is_lineage: bool,
    blocks: usize,
    rows: usize,
    bytes: u64,
    scan_base: u64,
    write_base: u64,
    started_at: Instant,
}

impl RoundProgressInfo {
    fn from_round_plan(plan: &ReclusterRoundPlan, scan_base: u64, write_base: u64) -> Self {
        let (layout, is_lineage, blocks, rows, bytes) = match plan {
            ReclusterRoundPlan::Range(p) => (
                "range",
                p.use_lineage_gather,
                p.total_input_blocks(),
                p.total_rows,
                p.total_bytes as u64,
            ),
            ReclusterRoundPlan::Hilbert(p) => (
                "hilbert",
                false,
                p.tasks.iter().map(|t| t.parts.len()).sum(),
                p.tasks.iter().map(|t| t.total_rows).sum(),
                p.tasks.iter().map(|t| t.total_bytes as u64).sum(),
            ),
            ReclusterRoundPlan::Vector(p) => (
                "vector",
                false,
                p.tasks.iter().map(|t| t.parts.len()).sum(),
                p.tasks.iter().map(|t| t.total_rows).sum(),
                p.tasks.iter().map(|t| t.total_bytes as u64).sum(),
            ),
        };
        Self {
            layout,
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
        if cur_status.ends_with("begin commit")
            || cur_status.contains("[FUSE-RECLUSTER] stage=commit")
        {
            "commit"
        } else if self.blocks == 0 {
            "run(repack)"
        } else {
            match (self.layout, self.is_lineage, write_bytes > self.write_base) {
                ("range", true, false) => "run(range/lineage)",
                ("range", true, true) => "run(range/lineage_write)",
                ("range", false, false) => "run(range/shuffle)",
                ("range", false, true) => "run(range/sort_write)",
                ("hilbert", _, false) => "run(hilbert/scan_sort)",
                ("hilbert", _, true) => "run(hilbert/write)",
                _ if write_bytes > self.write_base => "run(vector/write)",
                _ => "run(vector/scan_sort)",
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
        assert!(is_retryable_recluster_error(&lineage_err, true, false));
        assert!(!is_retryable_recluster_error(&lineage_err, false, false));

        let overflow_err = ErrorCode::MemoryExceedsLimit(format!(
            "{RECLUSTER_RANGE_BUCKET_OVERFLOW}: bucket 0 exceeded cap"
        ));
        assert!(is_range_overflow_retry(&overflow_err, true));
        assert!(!is_range_overflow_retry(&overflow_err, false));
        assert!(is_retryable_recluster_error(&overflow_err, false, true));
        assert!(!is_retryable_recluster_error(&overflow_err, false, false));

        assert!(is_retryable_recluster_error(
            &ErrorCode::TableVersionMismatched("conflict"),
            false,
            false,
        ));
        assert!(!is_retryable_recluster_error(
            &ErrorCode::Internal("other error"),
            true,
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
