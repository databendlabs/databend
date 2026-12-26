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
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::SystemTime;

use async_channel::Receiver;
use databend_common_ast::parser::SqlSecrets;
use databend_common_base::base::Progress;
use databend_common_base::base::SpillProgress;
use databend_common_base::base::WatchNotify;
use databend_common_base::base::short_sql;
use databend_common_base::runtime::ExecutorStatsSnapshot;
use databend_common_base::runtime::IoStats;
use databend_common_base::runtime::IoStatsSnapshot;
use databend_common_base::runtime::MemStat;
use databend_common_base::runtime::PerfConfig;
use databend_common_base::runtime::PerfEvent;
use databend_common_base::runtime::QueryPerf;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::drop_guard;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_catalog::statistics::data_cache_statistics::DataCacheMetrics;
use databend_common_catalog::table_context::ContextError;
use databend_common_catalog::table_context::StageAttachment;
use databend_common_component::BroadcastRegistry;
use databend_common_component::CopyState;
use databend_common_component::MutationState;
use databend_common_component::ResultCacheState;
use databend_common_component::SegmentLocationsState;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::QuerySpecificValues;
use databend_common_management::RoleApi;
use databend_common_meta_app::principal::OwnershipInfo;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::tenant::Tenant;
use databend_common_pipeline::core::PlanProfile;
use databend_common_settings::Settings;
use databend_common_sql::QueryLineage;
use databend_common_storage::DataOperator;
use databend_common_storage::StorageMetrics;
use databend_common_storages_fuse::operations::RowFetchSemaphores;
use databend_common_storages_stream::stream_table::StreamTable;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_common_users::UserApiProvider;
use databend_storages_common_session::ReclusterWriteHint;
use databend_storages_common_session::ResolvedTempTables;
use databend_storages_common_session::SessionState;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use parking_lot::Mutex;
use parking_lot::RwLock;
use uuid::Uuid;

use crate::clusters::Cluster;
use crate::clusters::ClusterDiscovery;
use crate::interpreters::access_log::ObjectDomain;
use crate::interpreters::common::LineageOrigin;
use crate::meta_service_error;
use crate::pipelines::executor::PlanNodeMemoryUsage;
use crate::pipelines::executor::QueryPipelineExecutor;
use crate::pipelines::processors::transforms::MaterializedCtePayload;
use crate::servers::flight::v1::packets::NodePerfCounters;
use crate::sessions::BuildInfoRef;
use crate::sessions::Session;
use crate::sessions::query_affect::QueryAffect;
use crate::sessions::runtime_filter_state::RuntimeFilterState;
use crate::spillers;
use crate::storages::Table;
use crate::table_maintenance::ForegroundRequest;
use crate::table_maintenance::MaintenanceReservation;
use crate::table_maintenance::TableMaintenanceService;

struct MaintenanceRunState {
    reservation: Arc<MaintenanceReservation>,
    publication: Mutex<MaintenancePublication>,
}

#[derive(Default)]
struct MaintenancePublication {
    active: usize,
    cancellation: Option<ErrorCode>,
    forced: bool,
}

struct MaintenancePublicationGuard {
    shared: Arc<QueryContextShared>,
    armed: bool,
}

impl Drop for MaintenancePublicationGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let cancellation = {
            let state = self.shared.maintenance.read();
            let mut publication = state
                .as_ref()
                .expect("active maintenance")
                .publication
                .lock();
            publication.active -= 1;
            (publication.active == 0)
                .then(|| publication.cancellation.clone())
                .flatten()
        };
        if let Some(cause) = cancellation {
            self.shared.kill(cause);
        }
    }
}

pub struct MemoryUpdater {
    pub memory_usage: AtomicUsize,
    pub peek_memory_usage: AtomicUsize,
}

type DatabaseAndTable = (String, String, String);

/// Data that needs to be shared in a query context.
pub struct QueryContextShared {
    // Query level
    pub(crate) query_settings: Arc<Settings>,
    /// total_scan_values for scan stats
    pub(super) total_scan_values: Arc<Progress>,
    /// scan_progress for scan metrics of datablocks (uncompressed)
    pub(super) scan_progress: Arc<Progress>,
    /// write_progress for write/commit metrics of datablocks (uncompressed)
    pub(super) write_progress: Arc<Progress>,
    /// Record how many bytes/rows have been spilled in join.
    pub(super) join_spill_progress: Arc<Progress>,
    /// Record how many bytes/rows have been spilled in agg.
    pub(super) agg_spill_progress: Arc<Progress>,
    /// Record how many bytes/rows have been spilled in group by
    pub(super) group_by_spill_progress: Arc<Progress>,
    /// Record how many bytes/rows have been spilled in window partition
    pub(super) window_partition_spill_progress: Arc<Progress>,
    /// result_progress for metrics of result datablocks (uncompressed)
    pub(super) result_progress: Arc<Progress>,
    pub(super) version: BuildInfoRef,
    error: Arc<Mutex<Option<ErrorCode<ContextError>>>>,
    warnings: Arc<Mutex<Vec<String>>>,
    pub(super) session: Arc<Session>,
    runtime: Arc<RwLock<Option<Arc<Runtime>>>>,
    pub(super) init_query_id: Arc<RwLock<String>>,
    /// Immutable queue identity, independent of client-supplied/reused query IDs.
    pub(super) queue_entry_key: Uuid,
    cluster_cache: Arc<RwLock<Arc<Cluster>>>,
    warehouse_cache: Arc<RwLock<Option<Arc<Cluster>>>>,
    running_query: Arc<RwLock<Option<String>>>,
    pub(super) query_secrets: RwLock<SqlSecrets>,
    running_query_kind: Arc<RwLock<Option<QueryKind>>>,
    running_query_text_hash: Arc<RwLock<Option<String>>>,
    running_query_parameterized_hash: Arc<RwLock<Option<String>>>,
    query_lineage: Arc<RwLock<Option<QueryLineage>>>,
    lineage_origin: Arc<RwLock<LineageOrigin>>,
    lineage_suppressed: AtomicBool,
    /// Set for a replayed submission: planning must not run SQL of its own.
    nested_execution_forbidden: AtomicBool,
    pending_lineage_logs: Arc<RwLock<Vec<String>>>,
    pub(super) audited_named_objects: Mutex<HashMap<ObjectDomain, HashSet<String>>>,
    /// The coordinator's role for audit attribution only, never for authorization.
    pub(super) remote_audit_role: OnceLock<Option<String>>,
    aborting: Arc<AtomicBool>,
    pub(super) abort_notify: Arc<WatchNotify>,
    pub(super) tables_refs: Arc<Mutex<HashMap<DatabaseAndTable, Arc<dyn Table>>>>,
    /// The ids of the databases this query read its tables from, by catalog and database name:
    /// the privilege checks reuse them instead of reading the databases again.
    database_ids: Mutex<HashMap<(String, String), u64>>,
    /// The names this query resolved to a temporary table. The catalogs of this query refuse a
    /// permanent table under one of them, see [`ResolvedTempTables`].
    resolved_temp_tables: ResolvedTempTables,
    pub(super) streams_refs: Arc<RwLock<HashMap<DatabaseAndTable, bool>>>,
    affect: Arc<Mutex<Option<QueryAffect>>>,
    pub(super) catalog_manager: Arc<CatalogManager>,
    pub(super) data_operator: DataOperator,
    executor: Arc<RwLock<Weak<QueryPipelineExecutor>>>,
    /// Round-scoped retryable abort (e.g. `RECLUSTER_RANGE_BUCKET_OVERFLOW`)
    /// delivered before `set_executor` attaches; never poisons `aborting`.
    pending_round_error: Arc<Mutex<Option<ErrorCode>>>,
    /// Monotonic generation for isolating distributed exchange rounds under one query.
    exchange_generation: AtomicUsize,
    stage_attachment: Arc<RwLock<Option<StageAttachment>>>,
    /// Local context creation time.
    pub(super) created_time: SystemTime,
    /// Query creation time on the coordinator, propagated unchanged to workers.
    /// On workers, this is query metadata independent of the local wall clock.
    /// Do not combine it with worker-local wall-clock timestamps to calculate
    /// elapsed time; use `created_time` for local context timing instead.
    pub(super) query_created_time: SystemTime,
    /// Shared by every function context of this query, for the planner cache.
    pub(super) query_specific_values: QuerySpecificValues,
    // now it is only set in query_log::log_query_finished
    pub(super) finish_time: RwLock<Option<SystemTime>>,
    pub(super) copy_state: CopyState,
    pub(super) mutation_state: MutationState,
    pub(super) recluster_writes: Mutex<HashMap<u64, ReclusterWriteHint>>,
    _foreground_request: Option<ForegroundRequest>,
    // Commit sinks in local fragments and the outer refresh hook must see the same hints.
    pub(super) written_segment_locs: SegmentLocationsState,
    pub(super) result_cache_state: ResultCacheState,
    pub(super) num_fragmented_block_hint: Arc<Mutex<HashMap<String, u64>>>,
    pub(super) enable_sort_spill: Arc<AtomicBool>,
    pub(super) enable_auto_analyze: Arc<AtomicBool>,
    maintenance: RwLock<Option<Box<MaintenanceRunState>>>,
    // Status info.
    pub(super) status: Arc<RwLock<String>>,

    // Client User-Agent
    pub(super) user_agent: Arc<RwLock<String>>,

    pub(super) query_profiles: Arc<RwLock<HashMap<Option<u32>, PlanProfile>>>,

    pub(super) runtime_filter_state: RuntimeFilterState,

    // Records query level data cache metrics
    pub(super) query_cache_metrics: DataCacheMetrics,

    pub(super) query_queued_duration: Arc<RwLock<Duration>>,

    pub(super) table_meta_timestamps: Arc<Mutex<HashMap<u64, TableMetaTimestamps>>>,

    pub(super) cluster_spill_progress: Arc<RwLock<HashMap<String, SpillProgress>>>,
    pub(super) spilled_files: Arc<RwLock<HashMap<spillers::Location, spillers::Layout>>>,
    pub(super) unload_callbacked: AtomicBool,
    pub(super) mem_stat: Arc<RwLock<Option<Arc<MemStat>>>>,
    pub(super) node_memory_usage: Arc<RwLock<HashMap<String, Arc<MemoryUpdater>>>>,

    pub(super) pruned_partitions_stats: Arc<RwLock<HashMap<u32, PartStatistics>>>,

    /// Object storage IO of this query on this node. Shared with the
    /// `TrackingPayload.io_stats` of the threads executing the query, so the
    /// global storage metrics layer records into it regardless of which
    /// table instance performed the IO.
    pub(super) local_io_stats: Arc<IoStats>,
    /// IO reported by remote nodes for this query. Remote nodes send deltas
    /// (see `StatisticsSender::send_io_stats`), so they are accumulated here.
    pub(super) remote_io_stats: Arc<IoStats>,
    /// Identifies this query on this node for on-demand profiling. Carried in
    /// the `TrackingPayload.perf_query_token` of the threads executing it.
    pub(super) perf_query_token: u64,

    pub(super) broadcast_registry: BroadcastRegistry,

    // QueryPerf configuration (profiler + hw counters)
    pub(super) perf_config: Mutex<PerfConfig>,
    /// What the reads of the statement may do with the caches (`TableContextCachePolicy`).
    pub(super) cache_policy: RwLock<CachePolicy>,
    pub(super) nodes_perf: Arc<Mutex<HashMap<String, String>>>,
    pub(super) nodes_perf_counters: Arc<Mutex<HashMap<String, NodePerfCounters>>>,

    pub(super) materialized_cte_receivers:
        Arc<Mutex<HashMap<String, Vec<Receiver<MaterializedCtePayload>>>>>,
    /// Materialized CTEs read inside a recursive CTE, whose consumers are built only when
    /// the recursive steps run.
    pub(super) deferred_materialized_cte_consumers: Arc<Mutex<HashSet<String>>>,
    // Recursive CTE working tables, keyed by their per-query internal name.
    // They are private to this query: never registered in a catalog, so no other query
    // can resolve, rename or swap them. This must be shared across QueryContext instances
    // created from the same query, so every recursive source and scan sees the same tables.
    pub(super) recursive_cte_tables: Arc<RwLock<HashMap<String, Arc<dyn Table>>>>,
    pub(super) logical_recursive_cte_runtime_ids: Arc<RwLock<HashMap<u32, String>>>,

    /// Cached full visibility checker (ignore_ownership=false, Object::All).
    /// Shared across all QueryContext instances within this query.
    pub(super) visibility_checker_cache: tokio::sync::OnceCell<Arc<GrantObjectVisibilityChecker>>,

    /// All ownerships of the tenant, listed at most once in a query: the privilege check of a
    /// statement and the visibility checker can both need them.
    ownerships_cache: tokio::sync::OnceCell<Arc<Vec<OwnershipInfo>>>,

    /// Sequence visibility checker shared by the query: `nextval` asks for it per VALUES row
    /// and per block, and building it lists all sequence ownerships.
    pub(super) sequence_visibility_checker_cache:
        tokio::sync::OnceCell<Arc<GrantObjectVisibilityChecker>>,

    /// Limits concurrent RowFetch reads, in-flight chunks, and decodes across all pipelines and
    /// QueryContext instances belonging to this query on the local node.
    row_fetch_semaphores: OnceLock<RowFetchSemaphores>,

    #[cfg(feature = "python-udf")]
    pub(super) python_udf_workers:
        Mutex<Option<Arc<databend_query_script_udf_support::PythonQueryWorkers>>>,
}

impl QueryContextShared {
    pub fn try_create(
        session: Arc<Session>,
        cluster_cache: Arc<Cluster>,
        version: BuildInfoRef,
        query_created_time: Option<SystemTime>,
    ) -> Result<Arc<QueryContextShared>> {
        let created_time = SystemTime::now();
        let query_created_time = query_created_time.unwrap_or(created_time);
        let queue_entry_key = Uuid::new_v4();
        let foreground_request = TableMaintenanceService::track_foreground(&session.get_type());
        Ok(Arc::new(QueryContextShared {
            query_settings: Settings::create(session.get_current_tenant()),
            catalog_manager: CatalogManager::instance(),
            session,
            cluster_cache: Arc::new(RwLock::new(cluster_cache)),
            data_operator: DataOperator::instance(),
            init_query_id: Arc::new(RwLock::new(queue_entry_key.to_string())),
            queue_entry_key,
            total_scan_values: Arc::new(Progress::create()),
            scan_progress: Arc::new(Progress::create()),
            result_progress: Arc::new(Progress::create()),
            write_progress: Arc::new(Progress::create()),
            version,
            error: Arc::new(Mutex::new(None)),
            warnings: Arc::new(Mutex::new(vec![])),
            runtime: Arc::new(RwLock::new(None)),
            running_query: Arc::new(RwLock::new(None)),
            query_secrets: Default::default(),
            running_query_kind: Arc::new(RwLock::new(None)),
            running_query_text_hash: Arc::new(RwLock::new(None)),
            running_query_parameterized_hash: Arc::new(RwLock::new(None)),
            query_lineage: Arc::new(RwLock::new(None)),
            lineage_origin: Arc::new(RwLock::new(LineageOrigin::default())),
            lineage_suppressed: AtomicBool::new(false),
            nested_execution_forbidden: AtomicBool::new(false),
            audited_named_objects: Mutex::default(),
            remote_audit_role: OnceLock::new(),
            pending_lineage_logs: Arc::new(RwLock::new(Vec::new())),
            aborting: Arc::new(AtomicBool::new(false)),
            abort_notify: Arc::new(WatchNotify::new()),
            tables_refs: Arc::new(Mutex::new(HashMap::new())),
            database_ids: Default::default(),
            resolved_temp_tables: Default::default(),
            streams_refs: Default::default(),
            affect: Arc::new(Mutex::new(None)),
            executor: Arc::new(RwLock::new(Weak::new())),
            pending_round_error: Arc::new(Mutex::new(None)),
            exchange_generation: AtomicUsize::new(0),
            stage_attachment: Arc::new(RwLock::new(None)),
            created_time,
            query_created_time,
            query_specific_values: QuerySpecificValues::tracked(),
            finish_time: Default::default(),
            copy_state: Default::default(),
            mutation_state: Default::default(),
            recluster_writes: Default::default(),
            _foreground_request: foreground_request,
            written_segment_locs: Default::default(),
            result_cache_state: Default::default(),
            num_fragmented_block_hint: Default::default(),
            enable_sort_spill: Arc::new(AtomicBool::new(true)),
            enable_auto_analyze: Arc::new(AtomicBool::new(false)),
            maintenance: RwLock::new(None),
            status: Arc::new(RwLock::new("null".to_string())),
            user_agent: Arc::new(RwLock::new("null".to_string())),
            join_spill_progress: Arc::new(Progress::create()),
            agg_spill_progress: Arc::new(Progress::create()),
            group_by_spill_progress: Arc::new(Progress::create()),
            window_partition_spill_progress: Arc::new(Progress::create()),
            query_cache_metrics: DataCacheMetrics::new(),
            query_profiles: Arc::new(RwLock::new(HashMap::new())),
            runtime_filter_state: Default::default(),
            query_queued_duration: Arc::new(RwLock::new(Duration::from_secs(0))),
            table_meta_timestamps: Arc::new(Mutex::new(HashMap::new())),
            cluster_spill_progress: Default::default(),
            spilled_files: Default::default(),
            unload_callbacked: AtomicBool::new(false),
            warehouse_cache: Arc::new(RwLock::new(None)),
            mem_stat: Arc::new(RwLock::new(None)),
            node_memory_usage: Arc::new(RwLock::new(HashMap::new())),
            pruned_partitions_stats: Arc::new(RwLock::new(HashMap::new())),
            local_io_stats: ThreadTracker::io_stats().cloned().unwrap_or_default(),
            remote_io_stats: Default::default(),
            perf_query_token: match ThreadTracker::perf_query_token() {
                0 => QueryPerf::next_query_token(),
                inherited => inherited,
            },
            broadcast_registry: Default::default(),
            perf_config: Mutex::new(PerfConfig::default()),
            cache_policy: RwLock::new(CachePolicy::DEFAULT),
            nodes_perf: Arc::new(Mutex::new(HashMap::new())),
            nodes_perf_counters: Arc::new(Mutex::new(HashMap::new())),
            materialized_cte_receivers: Arc::new(Mutex::new(HashMap::new())),
            deferred_materialized_cte_consumers: Arc::new(Mutex::new(HashSet::new())),
            recursive_cte_tables: Arc::new(RwLock::new(HashMap::new())),
            logical_recursive_cte_runtime_ids: Arc::new(RwLock::new(HashMap::new())),
            visibility_checker_cache: Default::default(),
            ownerships_cache: Default::default(),
            sequence_visibility_checker_cache: Default::default(),
            row_fetch_semaphores: Default::default(),
            #[cfg(feature = "python-udf")]
            python_udf_workers: Default::default(),
        }))
    }

    pub(super) fn get_row_fetch_semaphores(
        &self,
        max_io_requests: usize,
        max_threads: usize,
    ) -> RowFetchSemaphores {
        self.row_fetch_semaphores
            .get_or_init(|| RowFetchSemaphores::new(max_io_requests, max_threads))
            .clone()
    }

    pub fn get_version(&self) -> &BuildInfoRef {
        &self.version
    }

    pub fn set_error<C>(&self, err: ErrorCode<C>) {
        let err = err.with_context("query context error");

        let mut guard = self.error.lock();
        if guard
            .as_ref()
            .is_none_or(|previous| previous.is_abort_propagation() && !err.is_abort_propagation())
        {
            *guard = Some(err);
        }
    }

    pub fn get_error(&self) -> Option<ErrorCode<ContextError>> {
        let guard = self.error.lock();
        (*guard).clone()
    }

    pub fn push_warning(&self, warn: String) {
        let mut guard = self.warnings.lock();
        (*guard).push(warn);
    }

    pub fn pop_warnings(&self) -> Vec<String> {
        let mut guard = self.warnings.lock();
        let warnings = (*guard).clone();
        (*guard).clear();
        warnings
    }

    pub(super) fn is_automatic_maintenance(&self) -> bool {
        self.maintenance.read().is_some()
    }

    pub(super) fn set_maintenance_reservation(
        self: &Arc<Self>,
        reservation: Arc<MaintenanceReservation>,
    ) -> Result<()> {
        let state = Box::new(MaintenanceRunState {
            reservation,
            publication: Mutex::default(),
        });
        let mut maintenance = self.maintenance.write();
        assert!(
            maintenance.is_none(),
            "maintenance is registered once per query"
        );
        // Shutdown cannot observe a registered context before its state is installed:
        // kill() takes this lock, and resources.close() calls kill() without its lock.
        state.reservation.register(Arc::downgrade(self))?;
        *maintenance = Some(state);
        Ok(())
    }

    pub(super) fn begin_maintenance_publication(self: &Arc<Self>) -> Result<Option<Box<dyn Send>>> {
        let maintenance = self.maintenance.read();
        let Some(state) = maintenance.as_ref() else {
            return Ok(None);
        };
        // Allocate before registering the critical section: allocation failure must
        // not leave an active count with no guard to release it.
        let mut guard = Box::new(MaintenancePublicationGuard {
            shared: self.clone(),
            armed: false,
        });
        let mut publication = state.publication.lock();
        if let Some(cause) = &publication.cancellation {
            return Err(cause.clone());
        }
        self.check_aborting()
            .map_err(|cause| cause.with_context("before maintenance publication"))?;
        publication.active += 1;
        guard.armed = true;
        Ok(Some(guard))
    }

    pub(crate) fn force_maintenance_cancellation(&self, cause: ErrorCode) {
        let publishing = self.maintenance.read().as_ref().is_some_and(|state| {
            let mut publication = state.publication.lock();
            publication.forced = true;
            publication
                .cancellation
                .get_or_insert_with(|| cause.clone());
            publication.active != 0
        });
        if publishing {
            log::warn!(query_id = self.init_query_id.read().as_str();
                "Maintenance publication exceeded cancellation grace; commit outcome may be unknown");
        }
        self.kill(cause);
    }

    pub fn kill<C>(&self, cause: ErrorCode<C>) {
        if let Some(state) = self.maintenance.read().as_ref() {
            let mut publication = state.publication.lock();
            let cancellation = cause
                .clone()
                .with_context("automatic maintenance cancellation");
            if cause.code() == ErrorCode::ABORTED_QUERY {
                publication.cancellation.get_or_insert(cancellation);
            } else {
                publication.cancellation = Some(cancellation);
            }
            // Lease loss, OOM and other execution failures must not be hidden by a
            // publication guard. Only cooperative query cancellation is deferred.
            if cause.code() == ErrorCode::ABORTED_QUERY
                && publication.active != 0
                && !publication.forced
            {
                return;
            }
        }
        #[cfg(feature = "python-udf")]
        if let Some(workers) = self.python_udf_workers.lock().as_ref() {
            workers.finish();
        }
        self.set_error(cause.clone());

        if let Some(executor) = self.executor.read().upgrade() {
            executor.finish(Some(cause));
        }

        self.aborting.store(true, Ordering::Release);
        self.abort_notify.notify_waiters();
        // TODO: Wait for the query to be processed (write out the last error)
    }

    pub fn set_cluster(&self, cluster: Arc<Cluster>) {
        let mut cluster_cache = self.cluster_cache.write();
        *cluster_cache = cluster;
    }

    pub fn get_cluster(&self) -> Arc<Cluster> {
        self.cluster_cache.read().clone()
    }

    pub async fn get_warehouse_clusters(&self) -> Result<Arc<Cluster>> {
        if let Some(warehouse) = self.warehouse_cache.read().as_ref() {
            return Ok(warehouse.clone());
        }

        let config = GlobalConfig::instance();
        let discovery = ClusterDiscovery::instance();
        let warehouse = discovery.discover_warehouse_nodes(&config).await?;

        let mut write_guard = self.warehouse_cache.write();

        if write_guard.is_none() {
            *write_guard = Some(warehouse);
        }

        Ok(write_guard.as_ref().cloned().expect("expect cluster."))
    }

    pub fn get_current_catalog(&self) -> String {
        self.session.get_current_catalog()
    }

    pub fn set_current_catalog(&self, catalog_name: String) {
        self.session.set_current_catalog(catalog_name)
    }

    pub fn get_aborting(&self) -> Arc<AtomicBool> {
        self.aborting.clone()
    }

    pub fn check_aborting(&self) -> Result<(), ContextError> {
        if self.aborting.load(Ordering::Acquire) {
            Err(self
                .get_error()
                .unwrap_or_else(|| ErrorCode::aborting().with_context("query aborted")))
        } else {
            Ok(())
        }
    }

    pub fn get_current_database(&self) -> String {
        self.session.get_current_database()
    }

    pub fn set_current_database(&self, new_database_name: String) {
        self.session.set_current_database(new_database_name);
    }

    pub fn get_current_user(&self) -> Result<UserInfo> {
        self.session.get_current_user()
    }

    pub fn get_current_role(&self) -> Option<RoleInfo> {
        self.session.get_current_role()
    }

    pub fn get_secondary_roles(&self) -> Option<Vec<String>> {
        self.session.get_secondary_roles()
    }

    /// Get all tables that already attached in this query.
    pub fn get_tables_refs(&self) -> Vec<Arc<dyn Table>> {
        let tables = self.tables_refs.lock();
        tables.values().cloned().collect()
    }

    /// Data metrics of the whole query.
    ///
    /// Byte and cost counters come from the per-query `IoStats` (local node plus
    /// the latest snapshot of every remote node). Partition counters come from
    /// the tables attached to this query, which is where pruning records them.
    /// Partition counters of the tables attached to this context.
    ///
    /// Only `partitions_scanned` / `partitions_total` are meaningful here; the
    /// byte and cost fields of the returned value are not populated. Storage IO
    /// of the query is accounted per query in `IoStats`, see [`Self::get_io_stats`].
    pub fn get_data_metrics(&self) -> StorageMetrics {
        let tables = self.get_tables_refs();
        // A stream and its ordinary source may expose the same metrics instance.
        let mut seen = HashSet::new();
        let table_metrics: Vec<Arc<StorageMetrics>> = tables
            .iter()
            .filter_map(|table| table.get_data_metrics())
            .filter(|metrics| seen.insert(Arc::as_ptr(metrics)))
            .collect();
        StorageMetrics::merge(&table_metrics)
    }

    /// The IO counter of this query on this node. Threads executing the query
    /// must carry it in their `TrackingPayload.io_stats`.
    pub fn get_local_io_stats(&self) -> Arc<IoStats> {
        self.local_io_stats.clone()
    }

    /// The on-demand profiling token of this query on this node. Threads
    /// executing the query must carry it in their
    /// `TrackingPayload.perf_query_token`.
    pub fn get_perf_query_token(&self) -> u64 {
        self.perf_query_token
    }

    /// Add an IO delta reported by a remote node.
    pub fn merge_remote_io_stats(&self, delta: &IoStatsSnapshot) {
        self.remote_io_stats.merge_snapshot(delta);
    }

    /// IO of the whole query: this node plus everything reported by remote nodes.
    pub fn get_io_stats(&self) -> IoStatsSnapshot {
        let mut stats = self.local_io_stats.snapshot();
        stats.merge(&self.remote_io_stats.snapshot());
        stats
    }

    pub fn get_tenant(&self) -> Tenant {
        self.session.get_current_tenant()
    }

    /// All ownerships of the tenant, listed once in the query.
    pub async fn list_ownerships(&self) -> Result<Arc<Vec<OwnershipInfo>>> {
        self.ownerships_cache
            .get_or_try_init(|| async {
                let ownerships = UserApiProvider::instance()
                    .role_api(&self.get_tenant())
                    .list_ownerships()
                    .await
                    .map_err(meta_service_error)?;
                Ok(Arc::new(ownerships.into_iter().map(|o| o.data).collect()))
            })
            .await
            .cloned()
    }

    /// Whether the query has listed all ownerships of the tenant.
    pub fn ownerships_listed(&self) -> bool {
        self.ownerships_cache.initialized()
    }

    pub fn get_settings(&self) -> Arc<Settings> {
        self.session.get_settings()
    }

    /// The session state for the catalogs of this query.
    pub fn session_state(&self) -> Result<SessionState> {
        let mut state = self.session.session_ctx.session_state()?;
        state.resolved_temp_tables = self.resolved_temp_tables.clone();
        Ok(state)
    }

    pub fn attach_table(&self, catalog: &str, database: &str, name: &str, table: Arc<dyn Table>) {
        let mut tables_refs = self.tables_refs.lock();
        let table_meta_key = (catalog.to_string(), database.to_string(), name.to_string());

        if let Entry::Vacant(v) = tables_refs.entry(table_meta_key) {
            v.insert(table);
        };
    }

    /// The id of a database this query read a table from, by the catalog and database names it
    /// was read by.
    pub fn get_resolved_database_id(&self, catalog: &str, database: &str) -> Option<u64> {
        self.database_ids
            .lock()
            .get(&(catalog.to_string(), database.to_string()))
            .copied()
    }

    #[async_backtrace::framed]
    pub async fn get_table(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
        max_batch_size: Option<u64>,
    ) -> Result<Arc<dyn Table>> {
        // Always get same table metadata in the same query
        let table_meta_key = (catalog.to_string(), database.to_string(), table.to_string());

        let already_in_cache = { self.tables_refs.lock().contains_key(&table_meta_key) };
        let res = match already_in_cache {
            false => {
                self.get_table_to_cache(catalog, database, table, max_batch_size)
                    .await?
            }
            true => self
                .tables_refs
                .lock()
                .get(&table_meta_key)
                .ok_or_else(|| ErrorCode::Internal("Logical error, it's a bug."))?
                .clone(),
        };

        Ok(res)
    }

    #[async_backtrace::framed]
    async fn get_table_to_cache(
        &self,
        catalog_name: &str,
        database: &str,
        table: &str,
        max_batch_size: Option<u64>,
    ) -> Result<Arc<dyn Table>> {
        let tenant = self.get_tenant();
        let table_meta_key = (
            catalog_name.to_string(),
            database.to_string(),
            table.to_string(),
        );
        let catalog = self
            .catalog_manager
            .get_catalog(tenant.tenant_name(), catalog_name, self.session_state()?)
            .await?;
        let (cache_table, db_id) = catalog
            .get_table_with_db_id(&tenant, database, table)
            .await?;
        let database_id = db_id.map(|db_id| ((catalog.name(), database.to_string()), db_id));
        let cache_table = self
            .cache_stream_source_table(catalog, cache_table, max_batch_size)
            .await?;

        self.cache_resolved_table(table_meta_key, cache_table, database_id)
    }

    fn cache_resolved_table(
        &self,
        table_meta_key: DatabaseAndTable,
        table: Arc<dyn Table>,
        database_id: Option<((String, String), u64)>,
    ) -> Result<Arc<dyn Table>> {
        let mut tables_refs = self.tables_refs.lock();
        match tables_refs.entry(table_meta_key) {
            Entry::Occupied(v) => Ok(v.get().clone()),
            Entry::Vacant(v) => {
                // Keep the database id read with the table kept, not one of a concurrent read.
                if let Some((key, db_id)) = database_id {
                    let bound_id = *self.database_ids.lock().entry(key).or_insert(db_id);
                    if bound_id != db_id {
                        let (catalog_name, database, _) = v.key();
                        return Err(ErrorCode::DatabaseVersionMismatched(format!(
                            "Database '{catalog_name}.{database}' changed from ID {bound_id} to {db_id} while resolving tables. Retry the statement."
                        )));
                    }
                }
                Ok(v.insert(table).clone())
            }
        }
    }

    // Bind streams to their own batch snapshots, separately from ordinary table refs.
    #[async_backtrace::framed]
    async fn cache_stream_source_table(
        &self,
        catalog: Arc<dyn Catalog>,
        table: Arc<dyn Table>,
        max_batch_size: Option<u64>,
    ) -> Result<Arc<dyn Table>> {
        if !table.is_stream() {
            return Ok(table);
        }

        let stream = StreamTable::try_from_table(table.as_ref())?;
        // Keep the shared-database identity check even when restoring a pinned source.
        let source_database_name = stream
            .source_database_name(catalog.as_ref(), &self.get_tenant())
            .await?;
        let stream_desc = &stream.get_table_info().desc;
        // Always validate and reuse the transaction's stream batch, even when
        // this query has already referenced the ordinary source table.
        let source_table = match catalog.get_stream_source_table(stream_desc, max_batch_size)? {
            Some(source_table) => source_table,
            None => {
                let source_table_name = stream.source_table_name(catalog.as_ref()).await?;
                let meta_key = (
                    catalog.name(),
                    source_database_name.to_string(),
                    source_table_name.to_string(),
                );
                let cached_source = self.tables_refs.lock().get(&meta_key).cloned();
                let source = match cached_source {
                    Some(source) => source,
                    None => {
                        let (source, db_id) = catalog
                            .get_table_with_db_id(
                                &self.get_tenant(),
                                &source_database_name,
                                &source_table_name,
                            )
                            .await
                            .map_err(|err| {
                                if matches!(
                                    err.code(),
                                    ErrorCode::LICENSE_KEY_INVALID | ErrorCode::LICENSE_KEY_EXPIRED
                                ) {
                                    return err;
                                }
                                ErrorCode::IllegalStream(format!(
                                    "Cannot get base table '{}'.'{}' from stream {}, cause: {}",
                                    source_database_name,
                                    source_table_name,
                                    stream_desc,
                                    err.message()
                                ))
                            })?;
                        // Only the full source belongs in the ordinary table cache.
                        let database_id =
                            db_id.map(|id| ((catalog.name(), source_database_name.clone()), id));
                        self.cache_resolved_table(meta_key, source, database_id)?
                    }
                };
                let source_table = stream
                    .navigate_within_batch_limit(
                        source,
                        max_batch_size,
                        self.get_settings()
                            .get_enable_stream_batch_snapshot_forward_scan()?,
                        self.get_settings().get_s3_storage_class()?,
                    )
                    .await?;
                catalog.cache_stream_source_table(
                    stream.get_table_info().clone(),
                    source_table.get_table_info().clone(),
                    max_batch_size,
                );
                source_table
            }
        };

        Ok(stream.bind_source(source_table, source_database_name, max_batch_size))
    }

    pub fn evict_table_from_cache(&self, catalog: &str, database: &str, table: &str) -> Result<()> {
        let table_meta_key = (catalog.to_string(), database.to_string(), table.to_string());
        let mut tables_refs = self.tables_refs.lock();
        tables_refs.remove(&table_meta_key);
        Ok(())
    }

    pub fn clear_tables_cache(&self) {
        let mut tables_refs = self.tables_refs.lock();
        tables_refs.clear();
        self.database_ids.lock().clear();
    }

    /// Init runtime when first get
    pub fn try_get_runtime(&self) -> Result<Arc<Runtime>> {
        let mut query_runtime = self.runtime.write();

        match &*query_runtime {
            Some(query_runtime) => Ok(query_runtime.clone()),
            None => {
                // To avoid possible deadlock, we should keep at least two threads.
                let runtime = Arc::new(Runtime::with_worker_threads(
                    2,
                    Some("query-ctx".to_string()),
                )?);
                *query_runtime = Some(runtime.clone());
                Ok(runtime)
            }
        }
    }

    pub fn get_runtime(&self) -> Option<Arc<Runtime>> {
        let query_runtime = self.runtime.read();
        (*query_runtime).clone()
    }

    pub fn attach_query_str(&self, kind: QueryKind, query: String) {
        self.attach_query_kind(kind);

        // `create view as view_query` the view_query should not cover create view
        if !self.get_query_str().is_empty() {
            return;
        }
        let mut running_query = self.running_query.write();
        // Callers attach masked SQL, see `Statement::to_mask_sql`.
        *running_query = Some(short_sql(
            query,
            self.get_settings()
                .get_short_sql_max_length()
                .unwrap_or(1000),
        ));
    }

    /// The first known kind wins, see `TableContextQueryIdentity::attach_query_kind`.
    pub fn attach_query_kind(&self, kind: QueryKind) {
        if kind != QueryKind::Unknown {
            self.running_query_kind.write().get_or_insert(kind);
        }
    }

    pub fn attach_query_hash(&self, text_hash: String, parameterized_hash: String) {
        {
            if self.get_query_text_hash().is_empty() {
                let mut running_query_hash = self.running_query_text_hash.write();
                *running_query_hash = Some(text_hash);
            }
        }

        {
            if self.get_query_parameterized_hash().is_empty() {
                let mut running_query_parameterized_hash =
                    self.running_query_parameterized_hash.write();
                *running_query_parameterized_hash = Some(parameterized_hash);
            }
        }
    }

    pub fn get_query_str(&self) -> String {
        let running_query = self.running_query.read();
        running_query.as_ref().unwrap_or(&"".to_string()).clone()
    }

    pub fn get_query_parameterized_hash(&self) -> String {
        let running_query_parameterized_hash = self.running_query_parameterized_hash.read();
        running_query_parameterized_hash
            .as_ref()
            .unwrap_or(&"".to_string())
            .clone()
    }

    pub fn get_query_text_hash(&self) -> String {
        let running_query_text_hash = self.running_query_text_hash.read();
        running_query_text_hash
            .as_ref()
            .unwrap_or(&"".to_string())
            .clone()
    }

    pub fn get_query_kind(&self) -> QueryKind {
        let running_query_kind = self.running_query_kind.read();
        running_query_kind
            .as_ref()
            .cloned()
            .unwrap_or(QueryKind::Unknown)
    }

    pub fn attach_query_lineage(&self, lineage: Option<QueryLineage>) {
        *self.query_lineage.write() = lineage;
    }

    pub fn get_query_lineage(&self) -> Option<QueryLineage> {
        self.query_lineage.read().clone()
    }

    pub fn attach_lineage_origin(&self, origin: LineageOrigin) {
        *self.lineage_origin.write() = origin;
    }

    pub fn get_lineage_origin(&self) -> LineageOrigin {
        self.lineage_origin.read().clone()
    }

    pub fn suppress_lineage(&self, suppressed: bool) {
        self.lineage_suppressed.store(suppressed, Ordering::Relaxed);
    }

    pub fn is_lineage_suppressed(&self) -> bool {
        self.lineage_suppressed.load(Ordering::Relaxed)
    }

    pub(crate) fn forbid_nested_execution(&self) {
        self.nested_execution_forbidden
            .store(true, Ordering::Relaxed);
    }

    pub(crate) fn is_nested_execution_forbidden(&self) -> bool {
        self.nested_execution_forbidden.load(Ordering::Relaxed)
    }

    pub(crate) fn attach_pending_lineage_logs(&self, logs: Vec<String>) {
        *self.pending_lineage_logs.write() = logs;
    }

    pub(crate) fn take_pending_lineage_logs(&self) -> Vec<String> {
        std::mem::take(&mut *self.pending_lineage_logs.write())
    }

    pub fn get_connection_id(&self) -> String {
        self.session.get_id()
    }

    pub fn get_affect(&self) -> Option<QueryAffect> {
        let guard = self.affect.lock();
        (*guard).clone()
    }

    pub fn set_affect(&self, affect: QueryAffect) {
        let mut guard = self.affect.lock();
        *guard = Some(affect);
    }

    pub fn set_executor(&self, executor: Arc<QueryPipelineExecutor>) -> Result<()> {
        let mut guard = self.executor.write();
        if let Some(err) = self.pending_round_error.lock().take() {
            executor.finish(Some(err.clone()));
            return Err(err);
        }
        match self.check_aborting() {
            Ok(_) => {
                *guard = Arc::downgrade(&executor);
                Ok(())
            }
            Err(err) => {
                executor.finish(Some(err.clone()));
                Err(err.with_context("failed to set executor"))
            }
        }
    }

    /// Cancel only the current pipeline executor for a round-scoped retryable
    /// error without permanently poisoning `aborting` / `error` on the shared context.
    pub fn finish_round_executor(&self, cause: ErrorCode) {
        let guard = self.executor.write();
        if let Some(executor) = guard.upgrade() {
            executor.finish(Some(cause));
        } else {
            *self.pending_round_error.lock() = Some(cause);
        }
    }

    pub fn clear_pending_round_error(&self) {
        *self.pending_round_error.lock() = None;
    }

    pub fn get_exchange_query_id(&self) -> String {
        let id = self.init_query_id.read().clone();
        let round = self.exchange_generation.load(Ordering::Relaxed);
        if round == 0 {
            id
        } else {
            format!("{id}-r{round}")
        }
    }

    pub fn next_exchange_generation(&self) {
        self.exchange_generation.fetch_add(1, Ordering::Relaxed);
    }

    pub fn get_stage_attachment(&self) -> Option<StageAttachment> {
        self.stage_attachment.read().clone()
    }

    pub fn attach_stage(&self, attachment: StageAttachment) {
        let mut stage_attachment = self.stage_attachment.write();
        *stage_attachment = Some(attachment);
    }

    pub fn get_query_created_time(&self) -> SystemTime {
        self.query_created_time
    }

    pub fn get_status_info(&self) -> String {
        let status = self.status.read();
        status.clone()
    }

    pub fn get_query_cache_metrics(&self) -> &DataCacheMetrics {
        &self.query_cache_metrics
    }

    pub fn get_executor_graph_dump(&self) -> String {
        match self.executor.read().upgrade() {
            None => String::new(),
            Some(executor) => executor.format_graph_nodes(),
        }
    }

    pub fn get_top_memory_plan_nodes(&self, limit: usize) -> Vec<PlanNodeMemoryUsage> {
        match self.executor.read().upgrade() {
            None => Vec::new(),
            Some(executor) => executor.top_memory_plan_nodes(limit),
        }
    }

    pub fn get_query_profiles(&self) -> Vec<PlanProfile> {
        if let Some(executor) = self.executor.read().upgrade() {
            self.add_query_profiles(&executor.fetch_profiling(false));
        }

        self.query_profiles
            .read()
            .values()
            .cloned()
            .map(|mut p| {
                p.annotate_variant_optimization_hint();
                p
            })
            .collect()
    }

    pub fn add_query_profiles(&self, profiles: &HashMap<u32, PlanProfile>) {
        let mut merged_profiles = self.query_profiles.write();

        for query_profile in profiles.values() {
            match merged_profiles.entry(query_profile.id) {
                Entry::Vacant(v) => {
                    v.insert(query_profile.clone());
                }
                Entry::Occupied(mut v) => {
                    v.get_mut().merge(query_profile);
                }
            };
        }
    }

    pub fn get_query_execution_stats(&self) -> Option<ExecutorStatsSnapshot> {
        if let Some(executor) = self.executor.read().upgrade() {
            return Some(executor.get_query_execution_stats());
        }
        None
    }

    pub fn set_query_memory_tracking(&self, mem_stat: Option<Arc<MemStat>>) {
        let mut mem_stat_guard = self.mem_stat.write();
        *mem_stat_guard = mem_stat;
    }

    pub fn get_query_memory_tracking(&self) -> Option<Arc<MemStat>> {
        self.mem_stat.read().clone()
    }

    pub fn get_node_memory_updater(&self, node: &str) -> Arc<MemoryUpdater> {
        {
            if let Some(v) = self.node_memory_usage.read().get(node) {
                return v.clone();
            }
        }

        let key = node.to_string();
        let node_memory_updater = Arc::new(MemoryUpdater {
            memory_usage: AtomicUsize::new(0),
            peek_memory_usage: AtomicUsize::new(0),
        });

        let mut guard = self.node_memory_usage.write();
        guard.insert(key, node_memory_updater.clone());
        node_memory_updater
    }

    pub fn get_nodes_memory_usage(&self) -> usize {
        let mut memory_usage = {
            match self.mem_stat.read().as_ref() {
                None => 0,
                Some(mem_stat) => mem_stat.get_memory_usage(),
            }
        };

        for node_memory_updater in self.node_memory_usage.read().values() {
            memory_usage += node_memory_updater.memory_usage.load(Ordering::Relaxed);
        }

        memory_usage
    }

    pub fn get_max_node_memory_usage(&self) -> usize {
        let mut max_usage = match self.mem_stat.read().as_ref() {
            None => 0,
            Some(mem_stat) => mem_stat.get_memory_usage(),
        };

        for node_memory_updater in self.node_memory_usage.read().values() {
            max_usage = max_usage.max(node_memory_updater.memory_usage.load(Ordering::Relaxed));
        }

        max_usage
    }

    /// Clear current remote node memory watermarks after a sub-round finishes
    /// (preserving `peek_memory_usage` for query telemetry) so stale remote
    /// heartbeats do not poison subsequent round planning.
    pub fn reset_remote_nodes_memory_usage(&self) {
        for node_memory_updater in self.node_memory_usage.read().values() {
            node_memory_updater.memory_usage.store(0, Ordering::Relaxed);
        }
    }

    pub fn get_nodes_peek_memory_usage(&self) -> HashMap<String, usize> {
        let memory_usage = {
            match self.mem_stat.read().as_ref() {
                None => 0,
                Some(mem_stat) => std::cmp::max(0, mem_stat.get_peak_memory_usage()) as usize,
            }
        };

        let mut nodes_peek_memory_usage = HashMap::new();

        nodes_peek_memory_usage
            .insert(GlobalConfig::instance().query.node_id.clone(), memory_usage);

        for (node, node_memory_updater) in self.node_memory_usage.read().iter() {
            let peek_memory_usage = node_memory_updater
                .peek_memory_usage
                .load(Ordering::Relaxed);
            nodes_peek_memory_usage.insert(node.clone(), peek_memory_usage);
        }

        nodes_peek_memory_usage
    }

    pub fn get_pruned_partitions_stats(&self) -> HashMap<u32, PartStatistics> {
        self.pruned_partitions_stats.read().clone()
    }

    pub fn set_pruned_partitions_stats(&self, plan_id: u32, stats: PartStatistics) {
        self.pruned_partitions_stats
            .write()
            .entry(plan_id)
            .and_modify(|s| s.merge(&stats))
            .or_insert(stats);
    }

    pub fn clear_pruned_partitions_stats(&self) {
        self.pruned_partitions_stats.write().clear();
    }

    pub fn merge_pruned_partitions_stats(&self, other: &HashMap<u32, PartStatistics>) {
        let mut guard = self.pruned_partitions_stats.write();
        for (plan_id, stats) in other.iter() {
            guard
                .entry(*plan_id)
                .and_modify(|s| s.merge(stats))
                .or_insert_with(|| stats.clone());
        }
    }

    pub fn set_perf_config(&self, config: PerfConfig) {
        *self.perf_config.lock() = config;
    }

    pub fn get_perf_config(&self) -> PerfConfig {
        self.perf_config.lock().clone()
    }

    pub fn set_perf_flag(&self, flag: bool) {
        self.perf_config.lock().profiler_enabled = flag;
    }

    pub fn get_perf_flag(&self) -> bool {
        self.perf_config.lock().profiler_enabled
    }

    pub fn get_nodes_perf(&self) -> Arc<Mutex<HashMap<String, String>>> {
        self.nodes_perf.clone()
    }

    pub fn set_nodes_perf(&self, node: String, perf: String) {
        let mut nodes_perf = self.nodes_perf.lock();
        nodes_perf.insert(node, perf);
    }

    pub fn set_nodes_perf_counters(&self, node: String, counters: NodePerfCounters) {
        let mut guard = self.nodes_perf_counters.lock();
        guard.insert(node, counters);
    }

    pub fn get_nodes_perf_counters(&self) -> HashMap<String, NodePerfCounters> {
        self.nodes_perf_counters.lock().clone()
    }

    pub fn collect_local_perf_counters(&self, node_id: String) {
        if let Some(executor) = self.executor.read().upgrade() {
            let new = executor.fetch_perf_counters();
            if !new.counters.is_empty() {
                let mut guard = self.nodes_perf_counters.lock();
                match guard.entry(node_id) {
                    std::collections::hash_map::Entry::Vacant(e) => {
                        e.insert(new);
                    }
                    std::collections::hash_map::Entry::Occupied(mut e) => {
                        let existing = e.get_mut();
                        for (plan_key, new_events) in new.counters {
                            if let Some((_, existing_events)) =
                                existing.counters.iter_mut().find(|(k, _)| *k == plan_key)
                            {
                                for (event, pv) in new_events {
                                    let e = existing_events.entry(event).or_default();
                                    e.count += pv.count;
                                    e.multiplexed = e.multiplexed || pv.multiplexed;
                                }
                            } else {
                                existing.counters.push((plan_key, new_events));
                            }
                        }
                    }
                }
            }
        }
    }

    pub fn set_perf_events(&self, event_groups: Vec<Vec<PerfEvent>>) {
        self.perf_config.lock().event_groups = event_groups;
    }

    pub fn get_perf_events(&self) -> Vec<Vec<PerfEvent>> {
        self.perf_config.lock().event_groups.clone()
    }
}

impl Drop for QueryContextShared {
    fn drop(&mut self) {
        drop_guard(move || {
            // last_query_id() should return the query_id of the last executed statement,
            // so we set it when the current context drops
            // to avoid returning the query_id of the current statement.
            self.session
                .session_ctx
                .update_query_ids_results(self.init_query_id.read().clone(), None)
        })
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::session_type::SessionType;
    use databend_common_version::BUILD_INFO;

    use super::ErrorCode;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_kill_preserves_first_concrete_cause() -> anyhow::Result<()> {
        let fixture = TestFixture::setup().await?;
        let session = fixture.new_session_with_type(SessionType::MySQL).await?;
        let _ctx = session.create_query_context(&BUILD_INFO).await?;
        let shared = session.session_ctx.get_query_context_shared().unwrap();

        shared.kill(ErrorCode::aborting());
        assert_eq!(
            shared.check_aborting().unwrap_err().code(),
            ErrorCode::ABORTED_QUERY,
        );

        shared.kill(ErrorCode::QueryKilled("KILL QUERY"));
        assert_eq!(
            shared.check_aborting().unwrap_err().code(),
            ErrorCode::QUERY_KILLED,
        );

        shared.kill(ErrorCode::Internal("later failure"));
        assert_eq!(
            shared.check_aborting().unwrap_err().code(),
            ErrorCode::QUERY_KILLED,
        );
        Ok(())
    }
}
