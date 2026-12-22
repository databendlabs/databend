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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::CaptureLogSettings;
use databend_common_base::runtime::CatchUnwindFuture;
use databend_common_base::runtime::MemStat;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayloadExt;
use databend_common_base::runtime::spawn;
use databend_common_catalog::catalog::CATALOG_DEFAULT;
use databend_common_config::GlobalConfig;
use databend_common_config::InnerConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_expression::DataBlock;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::principal::SENSITIVE_SYSTEM_RESOURCE;
use databend_common_meta_app::storage::StorageParams;
use databend_common_sql::Planner;
use databend_common_storage::DataOperator;
use databend_common_storage::HistoryLogStorage;
use databend_common_storage::init_operator;
use databend_common_tracing::GlobalLogger;
use databend_common_tracing::HistoryTable;
use databend_common_tracing::get_all_history_table_names;
use databend_common_tracing::init_history_tables;
use databend_common_users::UserApiProvider;
use databend_meta_client::MetaGrpcClient;
use futures_util::TryStreamExt;
use futures_util::future::join_all;
use log::debug;
use log::error;
use log::info;
use log::warn;
use opendal::raw::normalize_root;
use parking_lot::Mutex;
use rand::random;
use tokio::time::Instant;
use tokio::time::sleep;
use uuid::Uuid;

use crate::clusters::ClusterDiscovery;
use crate::history_tables::alter_table::get_alter_table_sql;
use crate::history_tables::alter_table::get_log_table;
use crate::history_tables::alter_table::should_reset;
use crate::history_tables::catch_up::CatchUpWindow;
use crate::history_tables::error_handling::RetryBackoff;
use crate::history_tables::external::ExternalStorageConnection;
use crate::history_tables::external::get_external_storage_connection;
use crate::history_tables::meta::HistoryMetaHandle;
use crate::history_tables::session::create_session;
use crate::interpreters::InterpreterFactory;
use crate::interpreters::common::QueryFinishHooks;
use crate::sessions::BuildInfoRef;
use crate::sessions::QueryContext;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextTableAccess;

const DEAD_IN_SECS: u64 = 60;

pub struct GlobalHistoryLog {
    meta_handle: HistoryMetaHandle,
    interval: u64,
    tenant_id: String,
    stage_name: String,
    initialized: AtomicBool,
    retention_interval: usize,
    tables: Vec<Arc<HistoryTable>>,
    connection: Option<ExternalStorageConnection>,
    expected_storage: HistoryLogStorage,
    current_params: Mutex<Option<StorageParams>>,
    version: BuildInfoRef,
    _runtime: Arc<Runtime>,
}

impl GlobalHistoryLog {
    pub async fn init(cfg: &InnerConfig, version: BuildInfoRef) -> Result<()> {
        let connection = if let Some(params) = &cfg.log.history.storage_params {
            let connection = get_external_storage_connection(params);
            Some(connection)
        } else {
            None
        };
        let meta_client = MetaGrpcClient::try_new(&cfg.meta.to_meta_grpc_client_conf())
            .map_err(|_e| ErrorCode::Internal("Create MetaClient failed for SystemHistory"))?;
        let meta_handle = HistoryMetaHandle::new(meta_client, cfg.query.node_id.clone());
        let stage_name = cfg.log.history.stage_name.clone();
        let runtime = Arc::new(Runtime::with_worker_threads(
            2,
            Some("log-transform-worker".to_owned()),
        )?);

        let instance = Arc::new(Self {
            meta_handle,
            interval: cfg.log.history.interval as u64,
            tenant_id: cfg.query.tenant_id.tenant_name().to_string(),
            stage_name,
            initialized: AtomicBool::new(false),
            retention_interval: cfg.log.history.retention_interval,
            tables: init_history_tables(&cfg.log.history)?,
            connection,
            expected_storage: HistoryLogStorage::init(),
            current_params: Mutex::new(None),
            version,
            _runtime: runtime.clone(),
        });
        GlobalInstance::set(instance);
        if !cfg.log.history.transforms_enabled() {
            info!("History tables transform is disabled, only logging is enabled.");
            return Ok(());
        }
        runtime.spawn(async move {
            let mut backoff = RetryBackoff::default();
            while let Err(e) = GlobalHistoryLog::instance().work().await {
                let delay = backoff.next_delay();
                error!(
                    "System history tables initialization failed with {}, retry count {}, next retry in {} seconds",
                    e, backoff.failures(), delay.as_secs()
                );
                sleep(delay).await;
            }
        });
        Ok(())
    }

    pub fn instance() -> Arc<GlobalHistoryLog> {
        GlobalInstance::get()
    }

    /// Mark the system history log as initialized.
    ///
    /// GlobalHistoryLog rely on other services, so we need to wait
    /// for all services to be initialized before starting the work.
    pub async fn initialized(&self, log_only: bool) -> Result<()> {
        // Before any history table is loaded, so it gets its storage trust.
        if let Err(e) = self.set_expected_storage().await {
            if log_only {
                return Err(e);
            }
            warn!(
                "Failed to resolve log.history.storage with {}, background initialization will retry",
                e
            );
        }
        match async {
            should_reset(
                self.create_context().await?,
                self.expected_log_table()?.as_ref(),
            )
            .await
        }
        .await
        {
            // Preserve startup rejection of incompatible storage configurations.
            Err(e) if log_only || e.code() == ErrorCode::INVALID_CONFIG => return Err(e),
            Err(e) => warn!(
                "System history tables startup check failed with {}, background initialization will retry",
                e
            ),
            Ok(_) => {}
        }
        self.initialized.store(true, Ordering::SeqCst);
        // if log_only is true, this node will not have reset operation,
        // so we can set up operator here.
        if log_only {
            self.update_operator(true).await?;
            return Ok(());
        }
        Ok(())
    }

    pub async fn work(&self) -> Result<()> {
        self.wait_for_initialization().await;
        self.prepare().await?;
        self.update_operator(true).await?;
        info!("System history prepared successfully");

        let mut handles = vec![];

        self.spawn_transform_tasks(&mut handles).await;
        self.spawn_clean_tasks(&mut handles).await;

        join_all(handles).await;
        Ok(())
    }

    async fn wait_for_initialization(&self) {
        loop {
            if !self.initialized.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_secs(1)).await;
            } else {
                break;
            }
        }
    }

    async fn spawn_transform_tasks(&self, handles: &mut Vec<tokio::task::JoinHandle<()>>) {
        for table in self.tables.iter() {
            let table_clone = table.clone();
            let meta_key = format!("{}/history_log_transform", self.tenant_id);
            let log = GlobalHistoryLog::instance();

            let handle = spawn(async move {
                log.run_table_transform_loop(table_clone, meta_key).await;
            });
            handles.push(handle);
        }
    }

    async fn spawn_clean_tasks(&self, handles: &mut Vec<tokio::task::JoinHandle<()>>) {
        let sleep_time = Duration::from_mins(30 + random::<u64>() % 60);

        for table in self.tables.iter() {
            let table_clone = table.clone();
            let meta_key = format!("{}/history_log_clean", self.tenant_id);
            let log = GlobalHistoryLog::instance();

            let handle = spawn(async move {
                log.run_table_clean_loop(table_clone, meta_key, sleep_time)
                    .await;
            });
            handles.push(handle);
        }
    }

    async fn execute_sql(&self, sql: &str) -> Result<()> {
        let mut tracking_payload = ThreadTracker::new_tracking_payload();
        let query_id = Uuid::new_v4().to_string();
        tracking_payload.query_id = Some(query_id.clone());
        tracking_payload.io_stats = Some(std::sync::Arc::new(
            databend_common_base::runtime::IoStats::default(),
        ));
        tracking_payload.mem_stat = Some(MemStat::create(format!("Query-{}", query_id)));
        // prevent log table from logging its own logs
        tracking_payload.capture_log_settings = Some(CaptureLogSettings::capture_off());
        CatchUnwindFuture::create(tracking_payload.tracking(self.do_execute(sql, query_id)))
            .await
            .with_context(|| "history table SQL panicked")
            .flatten()
    }

    async fn do_execute(&self, sql: &str, query_id: String) -> Result<()> {
        let context = self.create_context().await?;
        context.update_init_query_id(query_id);
        let mut planner = Planner::new(context.clone());
        let (plan, _) = planner.plan_sql(sql).await?;
        let executor = InterpreterFactory::get(context.clone(), &plan).await?;
        let stream = executor
            .execute_with_hooks(context, QueryFinishHooks::nested_with_hooks())
            .await?;
        let _: Vec<DataBlock> = stream.try_collect::<Vec<_>>().await?;
        Ok(())
    }

    /// Create the stage, database and table if not exists
    pub async fn prepare(&self) -> Result<()> {
        let prepare_key = format!("{}/history_log_prepare/lock", self.tenant_id);
        let _guard = self.meta_handle.acquire(&prepare_key, 0).await?;

        self.set_expected_storage().await?;
        let expected_log_table = self.expected_log_table()?;
        if should_reset(self.create_context().await?, expected_log_table.as_ref()).await? {
            self.reset().await?;
        }

        if let Some(connection) = &self.connection {
            self.execute_sql(&connection.to_create_stage_sql(&self.stage_name))
                .await?;
            self.check_stage_storage(connection).await?;
        } else {
            let create_stage = format!("CREATE STAGE IF NOT EXISTS {}", self.stage_name);
            self.execute_sql(&create_stage).await?;
        }

        let create_db = "CREATE DATABASE IF NOT EXISTS system_history";
        self.execute_sql(create_db).await?;

        for table in self.tables.iter() {
            let mut create_table = table.create.clone();
            if let Some(connection) = &self.connection {
                create_table = connection.to_create_table_sql(&create_table, &table.name)
            };
            self.execute_sql(&create_table).await?;

            // Failing to alter an existing view would also stop the log collection of this node.
            if !self.is_history_table(&table.name).await? {
                warn!(
                    "system_history.{} is not a history log table on the configured storage, its log transform will not run",
                    table.name
                );
                continue;
            }

            let get_alter_sql =
                get_alter_table_sql(self.create_context().await?, &create_table, &table.name)
                    .await?;
            for alter_sql in get_alter_sql {
                info!("executing alter table: {}", alter_sql);
                self.execute_sql(&alter_sql).await?;
            }
        }
        Ok(())
    }

    /// The storage params of `log_history` expected from `log.history.storage`,
    /// `None` without external storage.
    fn expected_log_table(&self) -> Result<Option<StorageParams>> {
        if self.connection.is_none() {
            return Ok(None);
        }
        let expected = self
            .expected_storage
            .table("log_history")
            .ok_or_else(|| ErrorCode::Internal("log.history.storage has not been resolved yet"))?;
        Ok(Some(expected))
    }

    /// Whether `system_history.<table_name>` is a history log table this node
    /// maintains: a fuse table, and on `log.history.storage` if configured.
    async fn is_history_table(&self, table_name: &str) -> Result<bool> {
        let context = self.create_context().await?;
        let mut payload = ThreadTracker::new_tracking_payload();
        payload.capture_log_settings = Some(CaptureLogSettings::capture_off());
        let table = payload
            .tracking(context.get_table(CATALOG_DEFAULT, SENSITIVE_SYSTEM_RESOURCE, table_name))
            .await?;
        let info = table.get_table_info();
        if info.engine() != "FUSE" {
            return Ok(false);
        }
        if self.connection.is_none() {
            return Ok(true);
        }
        Ok(info.meta.storage_params.as_ref().is_some_and(|params| {
            self.expected_storage
                .matches_table(SENSITIVE_SYSTEM_RESOURCE, table_name, params)
        }))
    }

    /// Checks the tables a transform of `table_name` writes and reads.
    async fn check_transform_tables(&self, table_name: &str) -> Result<()> {
        for name in [table_name, "log_history"] {
            if !self.is_history_table(name).await? {
                return Err(ErrorCode::Internal(format!(
                    "system_history.{name} is not a history log table on the configured storage, skip the log transform"
                )));
            }
        }
        Ok(())
    }

    /// Resolves the stage and table storage params expected from
    /// `log.history.storage`.
    async fn set_expected_storage(&self) -> Result<()> {
        let Some(connection) = &self.connection else {
            return Ok(());
        };
        // All predefined tables, including ones this node does not maintain.
        let expected = connection
            .resolve_storage_params(&self.stage_name, get_all_history_table_names())
            .await?;
        self.expected_storage
            .set_stage(self.stage_name.clone(), expected.stage);
        self.expected_storage.set_tables(expected.tables);
        Ok(())
    }

    /// Recreates the stage from `log.history.storage` when the stored one no
    /// longer matches it, e.g. after the configured storage changed. The
    /// stage is fully derived from server config, so nothing else is lost.
    async fn check_stage_storage(&self, connection: &ExternalStorageConnection) -> Result<()> {
        if self.stage_matches().await? {
            return Ok(());
        }
        info!(
            "Stage {} does not match log.history.storage, recreating it",
            self.stage_name
        );
        self.execute_sql(&connection.to_create_or_replace_stage_sql(&self.stage_name))
            .await?;
        if !self.stage_matches().await? {
            warn!(
                "Stage {} still does not match log.history.storage after recreating it",
                self.stage_name
            );
        }
        Ok(())
    }

    async fn stage_matches(&self) -> Result<bool> {
        let tenant = self.create_context().await?.get_tenant();
        let stage = UserApiProvider::instance()
            .get_stage(&tenant, &self.stage_name)
            .await?;
        Ok(self.expected_storage.matches_stage(&stage))
    }

    pub async fn reset(&self) -> Result<()> {
        info!("Resetting system history tables");
        let drop_stage = format!("DROP STAGE IF EXISTS {}", self.stage_name);
        self.execute_sql(&drop_stage).await?;

        // drop all pre-defined history tables to keep the system_history's tables consistency
        let drop_tables = get_all_history_table_names()
            .iter()
            .map(|name| format!("DROP TABLE IF EXISTS system_history.{}", name))
            .collect::<Vec<_>>();
        for sql in drop_tables {
            self.execute_sql(&sql).await?;
        }
        Ok(())
    }

    async fn transform(
        &self,
        table: &HistoryTable,
        meta_key: &str,
        window: &mut CatchUpWindow,
    ) -> Result<bool> {
        self.check_transform_tables(&table.name).await?;

        // stage operator need to update when the params changed
        // this will happen when another node has updated the configuration
        if table.name == "log_history" {
            self.update_operator(false).await?;
        }

        let batch_number_key = format!("{}/{}/batch_number", meta_key, table.name);
        let batch_number_begin = self
            .meta_handle
            .get_u64_from_meta(&batch_number_key)
            .await?
            .unwrap_or(0);
        if table.name == "log_history" {
            let sqls = table.assemble_log_history_transforms(&self.stage_name, batch_number_begin);
            self.execute_transforms(&sqls).await?;
            self.meta_handle
                .set_u64_to_meta(&batch_number_key, batch_number_begin + 1)
                .await?;
            return Ok(false);
        }

        let batch_number_head = self
            .meta_handle
            .get_u64_from_meta(&self.log_history_batch_number_key())
            .await?
            .unwrap_or(0);
        if batch_number_begin >= batch_number_head {
            return Ok(false);
        }
        let batch_number_end = window.end(batch_number_begin, batch_number_head);
        let batches = batch_number_end - batch_number_begin;
        let sqls = table.assemble_normal_transforms(batch_number_begin, batch_number_end);
        if let Err(e) = self.execute_transforms(&sqls).await {
            window.on_failure(batches);
            warn!(
                "{} log transform of batches [{}, {}) failed, {} batches behind",
                table.name,
                batch_number_begin,
                batch_number_end,
                batch_number_head - batch_number_begin
            );
            return Err(e);
        }
        window.on_success(batches);
        self.meta_handle
            .set_u64_to_meta(&batch_number_key, batch_number_end)
            .await?;
        Ok(batch_number_end < batch_number_head)
    }

    fn log_history_batch_number_key(&self) -> String {
        format!(
            "{}/history_log_transform/log_history/batch_number",
            self.tenant_id
        )
    }

    /// The batch checkpoint is advanced only after every phase succeeds. Tables that configure
    /// additional phases must keep them replay-safe so a partial failure can retry the batch.
    async fn execute_transforms(&self, sqls: &[String]) -> Result<()> {
        for sql in sqls {
            self.execute_sql(sql).await?;
        }
        Ok(())
    }

    pub async fn update_operator(&self, force: bool) -> Result<()> {
        let log_history_table = get_log_table(self.create_context().await?).await?;
        if let Some(t) = log_history_table {
            let params_from_meta = t.get_table_info().meta.storage_params.clone();
            if let Some(params) = &params_from_meta
                && self.connection.is_some()
                && !self.expected_storage.matches_table(
                    SENSITIVE_SYSTEM_RESOURCE,
                    "log_history",
                    params,
                )
            {
                warn!(
                    "log_history table storage does not match log.history.storage, keep the current log operator"
                );
                return Ok(());
            }
            {
                let mut params = self.current_params.lock();
                if params.as_ref() != params_from_meta.as_ref() || force {
                    info!("log_history table storage params changed, update log operator");
                    *params = params_from_meta.clone();
                } else {
                    return Ok(());
                }
            }
            setup_operator(&params_from_meta).await?;
        }
        Ok(())
    }

    pub async fn clean(&self, table: &HistoryTable, meta_key: &str) -> Result<bool> {
        let got_permit = self
            .meta_handle
            .check_should_perform_clean(
                &format!("{}/{}/lock", meta_key, table.name),
                Duration::from_hours(self.retention_interval as u64).as_secs(),
            )
            .await?;
        if got_permit {
            let start = Instant::now();
            if let Some(delete) = &table.delete {
                self.execute_sql(delete).await?;
            }
            let delete_elapsed = start.elapsed().as_secs();
            let context = self.create_context().await?;
            if LicenseManagerSwitch::instance()
                .check_enterprise_enabled(context.get_license_key(), Feature::Vacuum)
                .is_ok()
            {
                let vacuum = format!("VACUUM TABLE system_history.{}", table.name);
                self.execute_sql(&vacuum).await?;
            }
            info!(
                "periodic retention operation on history log table '{}' completed successfully (delete {} secs, vacuum {} secs)",
                table.name,
                delete_elapsed,
                start.elapsed().as_secs() - delete_elapsed
            );
            return Ok(true);
        }
        Ok(false)
    }

    fn transform_sleep_duration(&self) -> Duration {
        Duration::from_millis(self.interval * 500 + random::<u64>() % (self.interval * 1000))
    }

    async fn run_table_transform_loop(&self, table: Arc<HistoryTable>, meta_key: String) {
        let mut backoff = RetryBackoff::default();
        let mut window = CatchUpWindow::default();
        loop {
            // 1. Acquire heartbeat
            let heartbeat_key = format!("{}/{}", meta_key, table.name);
            let heartbeat_guard = match self
                .meta_handle
                .create_heartbeat_task(&heartbeat_key, DEAD_IN_SECS)
                .await
            {
                Ok(Some(guard)) => guard,
                Ok(None) => {
                    sleep(self.transform_sleep_duration()).await;
                    continue;
                }
                Err(e) => {
                    let delay = backoff.next_delay();
                    error!(
                        "{} failed to create heartbeat with {}, retry count {}, next retry in {} seconds",
                        table.name,
                        e,
                        backoff.failures(),
                        delay.as_secs()
                    );
                    sleep(delay).await;
                    continue;
                }
            };

            debug!("{} acquired heartbeat, starting work loop", table.name);

            // 2. Start to work on the task, hold the heartbeat guard during the work
            let mut transform_cnt = 0;
            loop {
                // Check if heartbeat is lost or cancelled, indicating another instance took over
                // or the task should be terminated
                if heartbeat_guard.exited() {
                    info!("{} lost heartbeat, releasing and retrying", table.name);
                    break;
                }
                match self.transform(&table, &meta_key, &mut window).await {
                    Ok(has_more) => {
                        backoff.reset();
                        transform_cnt += 1;
                        if !has_more {
                            sleep(self.transform_sleep_duration()).await;
                        }
                        // Release heartbeat periodically to allow other nodes in the cluster
                        // to take over and ensure even task distribution across the cluster.
                        // Errors keep the heartbeat so retry backoff is not reset by a handover.
                        if transform_cnt % 200 == 0 {
                            break;
                        }
                    }
                    Err(e) => {
                        let delay = backoff.next_delay();
                        error!(
                            "{} log transform failed with {}, retry count {}, next retry in {} seconds",
                            table.name,
                            e,
                            backoff.failures(),
                            delay.as_secs()
                        );
                        self.meta_handle.record_error(&heartbeat_key, &e).await;
                        sleep(delay).await;

                        // On error(e.g. DUPLICATED_UPSERT_FILES), verify that our heartbeat is still valid (from this node).
                        // Purpose: avoid two nodes performing the same work concurrently.
                        // The periodic heartbeat loop would also detect the conflict, but it runs
                        // only around every 30 seconds; this check enables faster failover.
                        if e.code() == ErrorCode::DUPLICATED_UPSERT_FILES
                            || e.code() == ErrorCode::TABLE_ALREADY_LOCKED
                            || e.code() == ErrorCode::LEASE_EXPIRED
                            || e.code() == ErrorCode::TABLE_VERSION_MISMATCHED
                        {
                            if let Ok(valid) =
                                self.meta_handle.is_heartbeat_valid(&heartbeat_key).await
                            {
                                if !valid {
                                    info!("{} heartbeat lost during transform", table.name);
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            debug!("{} released heartbeat", table.name);
        }
    }

    async fn run_table_clean_loop(
        &self,
        table: Arc<HistoryTable>,
        meta_key: String,
        sleep_time: Duration,
    ) {
        loop {
            if let Err(e) = self.clean(&table, &meta_key).await {
                error!("{} log clean failed {}", table.name, e);
            }
            sleep(sleep_time).await;
        }
    }

    pub async fn create_context(&self) -> Result<Arc<QueryContext>> {
        // only need run the sql on the current node
        let cluster_discovery = ClusterDiscovery::instance();
        let dummy_cluster = cluster_discovery
            .single_node_cluster(&GlobalConfig::instance())
            .await?;

        let cluster_id = dummy_cluster.get_cluster_id()?;
        let session = create_session(&self.tenant_id, &cluster_id).await?;
        session.create_query_context_with_cluster(dummy_cluster, self.version, None)
    }
}

/// GlobalLogger initialization before the operator
/// This is a workaround for the current architecture.
pub async fn setup_operator(params: &Option<StorageParams>) -> Result<()> {
    // If it has specified storage_params, use it to initialize the operator.
    // Otherwise, use the default operator from global DataOperator.
    let op = match params {
        None => DataOperator::instance().operator(),
        Some(p) => {
            let mut new_p = p.clone();
            new_p = new_p.map_root(|root| {
                // replace `log_history` with empty string
                let new_root = root.replace("log_history/", "");
                normalize_root(new_root.as_str())
            });
            // Special handling for history tables.
            // Since history tables storage params are fully generated from config,
            // we can safely allow credential chain.
            if let StorageParams::S3(cfg) = &mut new_p {
                if cfg.allow_credential_chain.is_none() {
                    cfg.allow_credential_chain = Some(true);
                }
            }
            init_operator(&new_p)?
        }
    };
    GlobalLogger::instance().set_operator(op).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use databend_common_base::runtime::Runtime;
    use databend_common_config::GlobalConfig;
    use databend_common_exception::Result;
    use databend_common_meta_app::principal::StageInfo;
    use databend_common_meta_app::storage::StorageFsConfig;
    use databend_common_meta_app::storage::StorageParams;
    use databend_common_meta_app::tenant::Tenant;
    use databend_common_meta_store::MetaStore;
    use databend_common_storage::HistoryLogStorage;
    use databend_common_storage::is_history_log_table;
    use databend_common_tracing::HistoryTableConfig;
    use databend_common_tracing::init_history_tables;
    use databend_common_users::UserApiProvider;
    use databend_common_version::BUILD_INFO;
    use databend_meta_runtime::DatabendRuntime;
    use parking_lot::Mutex;

    use super::GlobalHistoryLog;
    use crate::history_tables::catch_up::CatchUpWindow;
    use crate::history_tables::external::get_external_storage_connection;
    use crate::history_tables::meta::HistoryMetaHandle;
    use crate::sessions::TableContextTableAccess;
    use crate::test_kits::ConfigBuilder;
    use crate::test_kits::TestFixture;

    fn fs_storage(dir: &tempfile::TempDir) -> StorageParams {
        StorageParams::Fs(StorageFsConfig {
            root: format!("{}/", dir.path().display()),
        })
    }

    async fn history_log(
        tenant: &Tenant,
        stage_name: &str,
        storage: StorageParams,
    ) -> Result<(GlobalHistoryLog, MetaStore)> {
        let store = MetaStore::new_local_testing::<DatabendRuntime>().await;
        // log_history and a table transformed from it.
        let mut history_config = GlobalConfig::instance().log.history.clone();
        history_config.on = true;
        history_config.log_only = false;
        if !history_config
            .tables
            .iter()
            .any(|t| t.table_name == "query_history")
        {
            history_config.tables.push(HistoryTableConfig {
                table_name: "query_history".to_string(),
                retention: None,
                invisible: false,
            });
        }
        let history_log = GlobalHistoryLog {
            meta_handle: HistoryMetaHandle::new(store.inner().clone(), "node".to_string()),
            interval: 1,
            tenant_id: tenant.tenant_name().to_string(),
            stage_name: stage_name.to_string(),
            initialized: AtomicBool::new(true),
            retention_interval: 1,
            tables: init_history_tables(&history_config)?,
            connection: Some(get_external_storage_connection(&storage)),
            expected_storage: HistoryLogStorage::init(),
            current_params: Mutex::new(None),
            version: &BUILD_INFO,
            _runtime: Arc::new(Runtime::with_worker_threads(1, None)?),
        };
        Ok((history_log, store))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_transform_requires_history_tables_on_configured_storage() -> Result<()> {
        let mut config = ConfigBuilder::create().config();
        config.storage.allow_insecure = false;
        let fixture = TestFixture::setup_with_config(&config).await?;
        let tenant = fixture.default_tenant();
        let history_dir = tempfile::tempdir()?;
        let (history_log, _store) =
            history_log(&tenant, "history_stage", fs_storage(&history_dir)).await?;
        history_log.prepare().await?;
        assert!(history_log.tables.len() > 1);
        for table in history_log.tables.iter() {
            history_log.check_transform_tables(&table.name).await?;
        }

        // log_history replaced by a view, or by a table on other storage.
        for (drop, create) in [
            (
                "DROP TABLE system_history.log_history",
                "CREATE VIEW system_history.log_history AS SELECT 1 AS a",
            ),
            (
                "DROP VIEW system_history.log_history",
                "CREATE TABLE system_history.log_history (a INT)",
            ),
        ] {
            history_log.execute_sql(drop).await?;
            history_log.execute_sql(create).await?;
            // Every transform reads or writes log_history.
            for table in history_log.tables.iter() {
                let err = history_log
                    .check_transform_tables(&table.name)
                    .await
                    .expect_err(create);
                assert!(err.message().contains("log_history"), "{create}: {err}");
            }
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_transform_loads_backlog_in_steps() -> Result<()> {
        let mut config = ConfigBuilder::create().config();
        config.storage.allow_insecure = false;
        let fixture = TestFixture::setup_with_config(&config).await?;
        let tenant = fixture.default_tenant();
        let history_dir = tempfile::tempdir()?;
        let (history_log, _store) =
            history_log(&tenant, "history_stage", fs_storage(&history_dir)).await?;
        history_log.prepare().await?;

        let table = history_log
            .tables
            .iter()
            .find(|t| t.name == "query_history")
            .unwrap();
        let meta_key = format!("{}/history_log_transform", history_log.tenant_id);
        let checkpoint_key = format!("{meta_key}/query_history/batch_number");
        let meta = &history_log.meta_handle;
        meta.set_u64_to_meta(&history_log.log_history_batch_number_key(), 1000)
            .await?;

        let mut window = CatchUpWindow::default();
        for (has_more, checkpoint) in [(true, 512), (false, 1000), (false, 1000)] {
            assert_eq!(
                history_log.transform(table, &meta_key, &mut window).await?,
                has_more
            );
            assert_eq!(
                meta.get_u64_from_meta(&checkpoint_key).await?,
                Some(checkpoint)
            );
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_prepare_leaves_views_alone() -> Result<()> {
        let mut config = ConfigBuilder::create().config();
        config.storage.allow_insecure = false;
        let fixture = TestFixture::setup_with_config(&config).await?;
        let tenant = fixture.default_tenant();
        let history_dir = tempfile::tempdir()?;
        let (history_log, _store) =
            history_log(&tenant, "history_stage", fs_storage(&history_dir)).await?;
        history_log.prepare().await?;

        history_log
            .execute_sql("DROP TABLE system_history.query_history")
            .await?;
        history_log
            .execute_sql("CREATE VIEW system_history.query_history AS SELECT 'q' AS query_id")
            .await?;
        history_log.prepare().await?;

        assert!(!history_log.is_history_table("query_history").await?);
        history_log.check_transform_tables("log_history").await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_prepare_recreates_stage_and_trusts_history_tables() -> Result<()> {
        let mut config = ConfigBuilder::create().config();
        config.storage.allow_insecure = false;
        let fixture = TestFixture::setup_with_config(&config).await?;
        let tenant = fixture.default_tenant();
        let stage_name = "history_stage";

        let history_dir = tempfile::tempdir()?;
        let other_dir = tempfile::tempdir()?;
        // A stage left with other storage, e.g. before the configured
        // storage changed.
        let other_stage = StageInfo::new_external_stage(fs_storage(&other_dir), false)
            .with_stage_name(stage_name);
        UserApiProvider::instance()
            .add_stage(&tenant, other_stage, false, None)
            .await?;

        let (history_log, _store) =
            history_log(&tenant, stage_name, fs_storage(&history_dir)).await?;
        history_log.prepare().await?;

        let stage = UserApiProvider::instance()
            .get_stage(&tenant, stage_name)
            .await?;
        assert!(
            history_log.expected_storage.matches_stage(&stage),
            "{stage:?}"
        );

        let catalog = fixture.new_query_ctx().await?.get_default_catalog()?;
        for table in history_log.tables.iter() {
            let table = catalog
                .get_table(&tenant, "system_history", &table.name)
                .await?;
            let info = table.get_table_info();
            let storage = info.meta.storage_params.as_ref().unwrap();
            assert!(
                is_history_log_table("system_history", &info.name, storage),
                "{}: {storage:?}",
                info.name
            );
        }

        // The log operator only follows a log_history table on the
        // configured storage.
        history_log.expected_storage.set_tables(HashMap::new());
        history_log.update_operator(true).await?;
        assert!(history_log.current_params.lock().is_none());
        history_log.set_expected_storage().await?;
        history_log.update_operator(true).await?;
        assert!(history_log.current_params.lock().is_some());
        Ok(())
    }
}
