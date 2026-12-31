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

// Logs from this module will show up as "[HTTP-QUERY] ...".
databend_common_tracing::register_module_tag!("[HTTP-QUERY]");

pub mod blocks_serializer;
mod credential_binding;
pub mod execute_state;
pub mod expirable;
pub mod expiring_map;
mod http_query;
mod http_query_context;
mod http_query_manager;
mod page_manager;
mod page_spill;
mod replay_safety;
mod result_cache_owner;
pub mod sized_spsc;

pub use credential_binding::CredentialBinding;
pub(crate) use execute_state::ExecuteState;
pub use execute_state::ExecuteStateKind;
pub(crate) use execute_state::Executor;
pub use execute_state::Progresses;
pub use expirable::ExpiringState;
pub use expiring_map::ExpiringMap;
pub use http_query::HttpQuery;
pub use http_query::HttpQueryRequest;
pub use http_query::HttpQueryResponseInternal;
pub use http_query::HttpSessionConf;
pub use http_query::HttpSessionStateInternal;
pub use http_query::ResponseState;
pub use http_query_context::HttpQueryContext;
pub(crate) use http_query_manager::CloseReason;
pub use http_query_manager::HttpQueryManager;
pub(crate) use http_query_manager::QueryOwner;
pub(crate) use http_query_manager::QueryStart;
pub use page_manager::PageManager;
pub use page_manager::ResponseData;
pub(crate) use replay_safety::ReplayRefusal;
pub(crate) use replay_safety::check_replay_safe;
pub use sized_spsc::Wait;
