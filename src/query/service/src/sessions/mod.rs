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

databend_common_tracing::register_module_tag!("[SESSION]");

mod query_affect;
pub mod query_ctx;
mod query_ctx_shared;
mod query_status;
mod queue_mgr;
mod runtime_filter_state;
mod session;
mod session_ctx;
mod session_info;
mod session_mgr;
mod session_mgr_metrics;
mod session_mgr_status;
mod session_privilege_mgr;
mod session_status;
mod task_owner_role;

pub use databend_common_base::base::BuildInfoRef;
pub use databend_common_catalog::table_context::prelude::*;
pub use query_affect::QueryAffect;
pub use query_ctx::QueryContext;
pub use query_ctx::convert_query_log_timestamp;
pub use query_ctx_shared::MemoryUpdater;
pub use query_ctx_shared::QueryContextShared;
pub use queue_mgr::AcquireQueueGuard;
pub use queue_mgr::QueriesQueueManager;
pub use queue_mgr::QueryEntry;
pub use queue_mgr::QueueData;
pub use queue_mgr::QueueManager;
pub use session::Session;
pub(crate) use session::temporary_table_session_prefix;
pub use session_ctx::AuthRole;
pub use session_ctx::SessionContext;
pub use session_info::ProcessInfo;
pub use session_mgr::SessionManager;
pub use session_mgr_status::SessionManagerStatus;
pub use session_privilege_mgr::SessionPrivilegeManager;
pub use session_status::SessionStatus;
pub use task_owner_role::TaskOwnerRole;
pub use task_owner_role::check_task_owner_role_caller;
pub use task_owner_role::run_as_task_owner_role;

/// Prefix for server-generated internal session ids exposed by `system.processes.id`.
/// A SQL KILL lookup-order hint, not a reserved client query-id namespace.
/// HTTP login/client-session ids are separate.
pub const INTERNAL_SESSION_ID_PREFIX: &str = "p-";
