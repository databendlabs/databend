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
use std::fmt;
use std::fmt::Display;
use std::fmt::Formatter;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;

use chrono::SecondsFormat;
use databend_common_base::JoinHandle;
use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::GlobalControlRuntime;
use databend_common_config::InnerConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::tenant::Tenant;
use databend_storages_common_session::TxnManagerRef;
use parking_lot::Mutex;
use parking_lot::RwLock;
use tokio::sync::OwnedMutexGuard;
use tokio::time::sleep;

use crate::servers::http::v1::HttpQueryContext;
use crate::servers::http::v1::query::http_query::ClientStateClosed;
use crate::servers::http::v1::query::http_query::HttpQuery;
use crate::servers::http::v1::query::http_query::ServerInfo;
use crate::servers::http::v1::query::http_query::TimeoutResult;
use crate::servers::http::v1::query::http_query::client_session_mismatch;
use crate::servers::http::v1::query::http_query::query_owner_mismatch;
use crate::servers::http::v1::query::page_manager::PageManager;

#[derive(Clone, Debug, Copy, Eq, PartialEq)]
pub enum CloseReason {
    Finalized,
    Canceled,
    TimedOut,
}

impl Display for CloseReason {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            CloseReason::Finalized => write!(f, "finalized"),
            CloseReason::Canceled => write!(f, "canceled"),
            CloseReason::TimedOut => write!(f, "timed out"),
        }
    }
}

/// Who may see a query ID while it is reserved, as [`HttpQuery::check_owner`]
/// and [`HttpQuery::check_client_session_id`] check once it is registered.
#[derive(Clone)]
pub(crate) struct QueryOwner {
    pub(crate) tenant: Tenant,
    pub(crate) user_name: String,
    pub(crate) client_session_id: Option<String>,
}

impl QueryOwner {
    pub(crate) fn of(ctx: &HttpQueryContext) -> Self {
        QueryOwner {
            tenant: ctx.authenticated_tenant.clone(),
            user_name: ctx.user_name.clone(),
            client_session_id: ctx.client_session_id.clone(),
        }
    }

    pub(crate) fn check(&self, ctx: &HttpQueryContext, check_session: bool) -> poem::Result<()> {
        if self.tenant != ctx.authenticated_tenant || self.user_name != ctx.user_name {
            return Err(query_owner_mismatch());
        }
        if check_session && self.client_session_id != ctx.client_session_id {
            return Err(client_session_mismatch());
        }
        Ok(())
    }
}

enum QueryEntry {
    Preparing(QueryOwner),
    Registered(Arc<HttpQuery>),
}

pub(crate) enum QueryStart {
    Reserved(QueryReservation),
    Existing(Arc<HttpQuery>),
    Preparing(QueryOwner),
}

pub(crate) struct QueryReservation {
    manager: Arc<HttpQueryManager>,
    query_id: String,
    registered: bool,
}

impl QueryReservation {
    /// Starts and publishes the query. The returned page manager guard is
    /// taken before publishing, so a retried submission cannot read or
    /// advance pages until the caller has read page 0.
    pub(crate) fn start(
        &mut self,
        mut query: HttpQuery,
        sql: String,
        params: Option<serde_json::Value>,
        require_read_only: bool,
    ) -> Result<(Arc<HttpQuery>, OwnedMutexGuard<PageManager>)> {
        // Nobody else can hold the lock of an unpublished query.
        let page_manager =
            query.page_manager.clone().try_lock_owned().map_err(|_| {
                ErrorCode::Internal("page manager of an unpublished query is locked")
            })?;
        // No await between spawning execution and publishing the query.
        query.start_query(sql, params, require_read_only)?;
        Ok((self.register(query), page_manager))
    }

    fn register(&mut self, query: HttpQuery) -> Arc<HttpQuery> {
        debug_assert_eq!(query.id, self.query_id);
        let query = Arc::new(query);
        {
            let mut queries = self.manager.queries.write();
            let entry = queries.entries.get_mut(&self.query_id).unwrap();
            debug_assert!(matches!(entry, QueryEntry::Preparing(_)));
            *entry = QueryEntry::Registered(query.clone());
            queries.num_active_queries += 1;
        }
        self.registered = true;
        self.manager.schedule_query_expiration(&query);
        query
    }
}

impl Drop for QueryReservation {
    fn drop(&mut self) {
        if !self.registered {
            // Preparation failed or the request was canceled before execution was spawned.
            let entry = self.manager.queries.write().entries.remove(&self.query_id);
            debug_assert!(matches!(entry, Some(QueryEntry::Preparing(_))));
        }
    }
}

#[derive(Default)]
struct Queries {
    entries: HashMap<String, QueryEntry>,
    num_active_queries: u64,
    last_query_end_at: Option<u64>,
}

impl Queries {
    fn get(&self, query_id: &str) -> Option<Arc<HttpQuery>> {
        match self.entries.get(query_id) {
            Some(QueryEntry::Registered(query)) => Some(query.clone()),
            _ => None,
        }
    }

    pub(crate) fn close(
        &mut self,
        query_id: &str,
        reason: CloseReason,
        now: u64,
        ctx: Option<&HttpQueryContext>,
    ) -> poem::error::Result<(Option<Arc<HttpQuery>>, Option<ClientStateClosed>)> {
        let q = self.get(query_id);
        if let Some(q) = q {
            // Authorize and mark closed under the same queries write lock. Only
            // the server-side timeout task closes queries without a request context.
            if let Some(ctx) = ctx {
                // This ID could have been reused since middleware authorized it.
                ctx.check_query_access(&q)?;
                q.check_owner(ctx)?;
                // Final consumes session state; cancellation may come from a
                // separate connection belonging to the same query owner.
                if matches!(reason, CloseReason::Finalized) {
                    q.check_client_session_id(&ctx.client_session_id)?;
                }
            }
            let closed_state = q.mark_closed(reason);
            if let Some(st) = closed_state {
                self.last_query_end_at = Some(now);
                self.num_active_queries = self.num_active_queries.saturating_sub(1);
                log::info!("Query {query_id} closed: {st:?}");
            }
            return Ok((Some(q), closed_state));
        }
        Ok((None, None))
    }

    pub(crate) fn status(&self) -> (u64, Option<u64>) {
        (self.num_active_queries, self.last_query_end_at)
    }
}

pub struct HttpQueryManager {
    pub(crate) start_instant: Instant,
    pub(crate) server_info: ServerInfo,
    queries: RwLock<Queries>,
    #[allow(clippy::type_complexity)]
    pub(crate) txn_managers: Arc<Mutex<HashMap<String, (TxnManagerRef, JoinHandle<()>)>>>,
}

impl HttpQueryManager {
    #[async_backtrace::framed]
    pub async fn init(cfg: &InnerConfig) -> Result<()> {
        GlobalInstance::set(Arc::new(HttpQueryManager {
            start_instant: Instant::now(),
            server_info: ServerInfo {
                id: cfg.query.node_id.clone(),
                start_time: chrono::Local::now().to_rfc3339_opts(SecondsFormat::Millis, false),
            },
            queries: Default::default(),
            txn_managers: Arc::new(Mutex::new(HashMap::new())),
        }));

        Ok(())
    }

    pub fn instance() -> Arc<HttpQueryManager> {
        GlobalInstance::get()
    }

    pub(crate) fn status(self: &Arc<Self>) -> (u64, Option<u64>) {
        self.queries.read().status()
    }

    pub(crate) fn get_query(self: &Arc<Self>, query_id: &str) -> Option<Arc<HttpQuery>> {
        self.queries.read().get(query_id)
    }

    pub(crate) fn reserve_query(self: &Arc<Self>, query_id: &str, owner: QueryOwner) -> QueryStart {
        let mut queries = self.queries.write();
        match queries.entries.get(query_id) {
            Some(QueryEntry::Preparing(owner)) => QueryStart::Preparing(owner.clone()),
            Some(QueryEntry::Registered(query)) => QueryStart::Existing(query.clone()),
            None => {
                queries
                    .entries
                    .insert(query_id.to_owned(), QueryEntry::Preparing(owner));
                QueryStart::Reserved(QueryReservation {
                    manager: self.clone(),
                    query_id: query_id.to_owned(),
                    registered: false,
                })
            }
        }
    }

    fn schedule_query_expiration(self: &Arc<Self>, query: &Arc<HttpQuery>) {
        let self_clone = self.clone();
        let query_id_clone = query.id.clone();
        let timeout_notify = query.timeout_notify.clone();

        // downgrade to weak reference
        // it may cannot destroy with final or kill when we hold ref of Arc<HttpQuery>
        let http_query_weak = Arc::downgrade(query);

        GlobalControlRuntime::instance()
            .runtime()
            .spawn(async move {
                loop {
                    let expire_res = match http_query_weak.upgrade() {
                        None => {
                            break;
                        }
                        Some(query) => query.check_timeout(),
                    };

                    match expire_res {
                        TimeoutResult::TimedOut => {
                            _ = self_clone
                                .close_query(&query_id_clone, CloseReason::TimedOut, None)
                                .await
                                .ok();
                        }
                        TimeoutResult::Sleep(t) => {
                            tokio::select! {
                                _ = sleep(t) => {}
                                _ = timeout_notify.notified() => {}
                            }
                        }
                        TimeoutResult::Remove => {
                            let mut queries = self_clone.queries.write();
                            queries.entries.remove(&query_id_clone);
                            log::info!("Query {query_id_clone} removed");
                            break;
                        }
                    }
                }
            });
    }

    #[async_backtrace::framed]
    pub(crate) async fn close_query(
        self: &Arc<Self>,
        query_id: &str,
        reason: CloseReason,
        ctx: Option<&HttpQueryContext>,
    ) -> poem::error::Result<Option<Arc<HttpQuery>>> {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("Time went backwards")
            .as_secs();
        let (query, closed_state) = self.queries.write().close(query_id, reason, now, ctx)?;
        if let Some(q) = &query {
            if let Some(st) = closed_state {
                q.kill(st.error_code(q.result_timeout_secs)).await;
            }
        }
        Ok(query)
    }

    #[async_backtrace::framed]
    pub(crate) fn add_txn(
        self: &Arc<Self>,
        last_query_id: String,
        txn_mgr: TxnManagerRef,
        timeout_secs: u64,
    ) {
        let mut txn_managers = self.txn_managers.lock();
        let deleter = {
            let self_clone = self.clone();
            let last_query_id_clone = last_query_id.clone();
            GlobalControlRuntime::instance()
                .runtime()
                .spawn(async move {
                    sleep(Duration::from_secs(timeout_secs)).await;
                    if self_clone.get_txn(&last_query_id_clone).is_some() {
                        log::info!(
                            "Transaction timed out after {} seconds, last_query_id = {}",
                            timeout_secs,
                            last_query_id_clone
                        );
                    }
                })
        };
        txn_managers.insert(last_query_id, (txn_mgr, deleter));
    }

    #[async_backtrace::framed]
    pub(crate) fn get_txn(self: &Arc<Self>, last_query_id: &str) -> Option<TxnManagerRef> {
        let mut txn_managers = self.txn_managers.lock();
        if let Some((txn_mgr, task_handle)) = txn_managers.remove(last_query_id) {
            task_handle.abort();
            Some(txn_mgr)
        } else {
            None
        }
    }

    pub(crate) fn check_sticky_for_txn(&self, last_node_id: &Option<String>) -> Result<()> {
        if let Some(id) = last_node_id {
            if self.server_info.id != *id {
                return Err(ErrorCode::SessionLost(format!(
                    "Transaction aborted because server restart or route error: expecting server {}, current one is {} started at {} ",
                    id, self.server_info.id, self.server_info.start_time
                )));
            }
        } else {
            return Err(ErrorCode::InvalidSessionState(
                "Transaction is active but missing server_info".to_string(),
            ));
        }
        Ok(())
    }

    pub(crate) fn on_heartbeat(
        &self,
        query_ids: Vec<String>,
        ctx: &HttpQueryContext,
    ) -> Vec<String> {
        let mut to_stop = vec![];
        for query_id in query_ids {
            let stop_heartbeat = self
                .queries
                .read()
                .get(&query_id)
                // Treat inaccessible queries like missing ones in this batch API.
                // Never refresh their expiration time or disclose their state.
                .map(|q| q.check_owner(ctx).is_err() || q.on_heartbeat())
                .unwrap_or(true);
            if stop_heartbeat {
                to_stop.push(query_id);
            }
        }
        to_stop
    }
}
