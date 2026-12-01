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

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;
use std::time::Duration;

use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::GlobalControlRuntime;
use databend_common_config::InnerConfig;
use databend_common_exception::Result;
use databend_common_meta_app::tenant::Tenant;
use databend_common_users::UserApiProvider;
use databend_storages_common_session::TempTblMgrRef;
use databend_storages_common_session::drop_all_temp_tables;
use log::error;
use log::info;
use log::warn;
use parking_lot::Mutex;
use tokio::time::Instant;

use crate::sessions::Session;
use crate::sessions::temporary_table_session_prefix;

// Allow time for a query node to clean up idle state before the meta handle expires.
const TTL_GRACE_PERIOD_META: Duration = Duration::from_secs(300);

struct SessionState {
    pub last_refresh_time: Instant,
    pub temp_tbl_mgr: TempTblMgrRef,
}

pub struct ClientSessionManager {
    /// state that
    /// 1. lives across query
    /// 2. only in memory
    /// 3. too large to store in client
    ///
    /// # Ops
    /// add:
    /// - create temp table
    ///
    /// rm:
    ///  - all temp table deleted
    ///  - session closed
    ///  - timeout
    ///
    /// refresh:
    ///  - auth (with min interval)
    session_state: Mutex<BTreeMap<String, SessionState>>,
    pub max_idle_time: Duration,
    pub min_refresh_interval: Duration,
}

impl ClientSessionManager {
    pub fn instance() -> Arc<ClientSessionManager> {
        GlobalInstance::get()
    }

    pub fn state_key(tenant: &Tenant, client_session_id: &str, user_name: &str) -> String {
        temporary_table_session_prefix(tenant, user_name, client_session_id)
    }

    #[async_backtrace::framed]
    pub async fn init(cfg: &InnerConfig) -> Result<()> {
        let mgr = Arc::new(Self {
            max_idle_time: Duration::from_secs(cfg.query.common.http_session_timeout_secs),
            min_refresh_interval: Duration::from_secs(
                (cfg.query.common.http_session_timeout_secs / 10).min(300),
            ),
            session_state: Default::default(),
        });
        GlobalInstance::set(mgr.clone());

        GlobalControlRuntime::instance()
            .runtime()
            .spawn(async move { Self::check_timeout(mgr).await });
        Ok(())
    }

    async fn check_timeout(self: Arc<Self>) {
        loop {
            let now = Instant::now();
            let mut remained = vec![];
            let mut expired = vec![];
            {
                let guard = self.session_state.lock();
                for (key, session_state) in &*guard {
                    if (now - session_state.last_refresh_time)
                        > self.max_idle_time + self.min_refresh_interval
                    {
                        expired.push((key.clone(), session_state.temp_tbl_mgr.clone()));
                    } else {
                        remained.push(key.clone());
                    }
                }
            };
            {
                let mut guard = self.session_state.lock();
                for (id, _) in expired.iter() {
                    guard.remove(id);
                }
            }
            let num_expired = expired.len();
            for (key, mgr) in expired {
                drop_all_temp_tables_with_logging(&key, mgr, "idle").await;
            }
            let elapsed = now.duration_since(Instant::now());

            if !(remained.is_empty() && num_expired == 0) {
                info!(
                    "[TEMP TABLE] cleanup {num_expired} sessions in {} millisecond, {} remained: {:?}",
                    elapsed.as_millis(),
                    remained.len(),
                    remained
                );
            }
            if elapsed < self.max_idle_time / 4 {
                tokio::time::sleep(self.max_idle_time / 4 - elapsed).await;
            }
        }
    }
    pub async fn try_refresh_state(
        &self,
        tenant: Tenant,
        sid: &str,
        user_name: &str,
    ) -> Result<()> {
        if self.refresh_in_memory_states(&tenant, sid, user_name) {
            self.refresh_session_handle(tenant, user_name.to_string(), sid)
                .await?;
            info!("refreshing session {}", sid);
        }
        Ok(())
    }

    pub async fn refresh_session_handle(
        &self,
        tenant: Tenant,
        user_name: String,
        client_session_id: &str,
    ) -> Result<()> {
        let client_session_api = UserApiProvider::instance().client_session_api(&tenant);
        client_session_api
            .upsert_client_session_id(
                &user_name,
                client_session_id,
                self.max_idle_time + self.min_refresh_interval + TTL_GRACE_PERIOD_META,
            )
            .await?;
        Ok(())
    }

    pub async fn drop_client_session_state(
        self: &Arc<Self>,
        tenant: &Tenant,
        user_name: &str,
        session_id: &str,
    ) -> Result<()> {
        let client_session_api = UserApiProvider::instance().client_session_api(tenant);
        client_session_api
            .drop_client_session_id(user_name, session_id)
            .await
            .ok();
        let state_key = Self::state_key(tenant, session_id, user_name);
        let state = self.session_state.lock().remove(&state_key);
        if let Some(state) = state {
            drop_all_temp_tables_with_logging(&state_key, state.temp_tbl_mgr, "closed").await;
        }
        Ok(())
    }

    pub fn refresh_in_memory_states(
        &self,
        tenant: &Tenant,
        client_session_id: &str,
        user_name: &str,
    ) -> bool {
        let key = Self::state_key(tenant, client_session_id, user_name);
        let mut guard = self.session_state.lock();
        if let Entry::Occupied(mut entry) = guard.entry(key) {
            let now = Instant::now();
            if now.duration_since(entry.get().last_refresh_time)
                > ClientSessionManager::instance().min_refresh_interval
            {
                entry.get_mut().last_refresh_time = Instant::now();
                return true;
            }
        }
        false
    }

    pub fn on_query_start(
        &self,
        tenant: &Tenant,
        client_session_id: &str,
        user_name: &str,
        session: &Arc<Session>,
    ) {
        let key = Self::state_key(tenant, client_session_id, user_name);
        let mut guard = self.session_state.lock();
        guard.entry(key).and_modify(|e| {
            if e.temp_tbl_mgr.lock().is_empty() {
                warn!("[TEMP TABLE] session={client_session_id} empty temp_tbl_mgr in ClientSessionManager.");
            } else {
                info!("[TEMP TABLE] session={client_session_id} restore temp_tbl_mgr");
                session.set_temp_tbl_mgr(e.temp_tbl_mgr.clone());
            }
        });
    }

    pub fn add_temp_tbl_mgr(&self, prefix: String, temp_tbl_mgr: TempTblMgrRef) {
        let mut guard = self.session_state.lock();
        let state = SessionState {
            last_refresh_time: Instant::now(),
            temp_tbl_mgr,
        };
        if guard.insert(prefix.clone(), state).is_none() {
            info!("[TEMP TABLE] session={prefix} added to ClientSessionManager");
        }
    }

    pub fn remove_temp_tbl_mgr(&self, prefix: String, temp_tbl_mgr: &TempTblMgrRef) {
        let mut guard = self.session_state.lock();
        let is_empty = { temp_tbl_mgr.lock().is_empty() };
        if is_empty {
            let removed_session_state = guard.remove(&prefix);
            // Defensive check that drop session state contains no temp tables
            if let Some(removed_session_state) = removed_session_state {
                assert!({ removed_session_state.temp_tbl_mgr.lock().is_empty() });
            }
            // all temp table dropped by user, data should have been removed when executing drop.
            info!("[TEMP TABLE] session={prefix} removed from ClientSessionManager");
        }
    }

    /// Get all temporary tables from all sessions
    pub fn get_all_temp_tables(
        &self,
    ) -> Result<Vec<(String, databend_common_meta_app::schema::TableInfo)>> {
        let mut all_temp_tables = Vec::new();
        let session_states = self.session_state.lock();
        for (session_key, session_state) in session_states.iter() {
            let temp_tables = session_state.temp_tbl_mgr.lock().list_tables()?;
            for table in temp_tables {
                all_temp_tables.push((session_key.clone(), table));
            }
        }
        Ok(all_temp_tables)
    }
}

pub async fn drop_all_temp_tables_with_logging(
    user_name_session_id: &str,
    mgr: TempTblMgrRef,
    reason: &str,
) {
    let start = std::time::Instant::now();

    match drop_all_temp_tables(user_name_session_id, mgr, reason).await {
        Ok(_) => {
            let duration = start.elapsed().as_millis();
            info!(
                "[TEMP TABLE] session={} clean up completed in {}ms",
                user_name_session_id, duration
            );
        }
        Err(e) => {
            let duration = start.elapsed().as_millis();
            error!(
                "[TEMP TABLE] session={} clean up failed after {}ms: error={:?}",
                user_name_session_id, duration, e
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_meta_app::tenant::Tenant;

    use super::ClientSessionManager;

    #[test]
    fn test_state_key_is_tenant_scoped() {
        let tenant_a = Tenant::new_literal("tenant_a");
        let tenant_b = Tenant::new_literal("tenant_b");
        let user_name = "analyst";
        let session_id = "018f2b74-0000-7000-8000-000000000001";

        assert_ne!(
            ClientSessionManager::state_key(&tenant_a, session_id, user_name),
            ClientSessionManager::state_key(&tenant_b, session_id, user_name)
        );
    }
}
