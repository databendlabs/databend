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

// Query futures contain deeply nested async binder and executor calls.
#![recursion_limit = "256"]
#![allow(internal_features)]
#![allow(
    clippy::derivable_impls,
    clippy::cloned_ref_to_slice_refs,
    clippy::collapsible_if,
    clippy::iter_kv_map,
    clippy::let_and_return,
    clippy::manual_is_multiple_of,
    clippy::needless_return,
    clippy::unnecessary_unwrap,
    clippy::uninlined_format_args,
    clippy::useless_asref
)]
#![feature(core_intrinsics)]
#![feature(arbitrary_self_types)]
#![allow(incomplete_features)]
#![feature(deref_patterns)]
#![feature(sync_unsafe_cell)]
#![allow(mismatched_lifetime_syntaxes)]
#![feature(iterator_try_reduce)]
#![allow(clippy::large_enum_variant)]
#![feature(try_blocks)]
#![feature(variant_count)]
#![feature(duration_constructors)]
#![allow(clippy::diverging_sub_expression)]
#![allow(clippy::arc_with_non_send_sync)]
#![feature(stmt_expr_attributes)]

extern crate core;

#[cfg(test)]
#[global_allocator]
static GLOBAL_ALLOCATOR: databend_common_base::mem_allocator::TrackingGlobalAllocator =
    databend_common_base::mem_allocator::TrackingGlobalAllocator::create();

pub mod auth;
pub mod builtin;
pub mod catalogs;
pub mod clusters;
pub mod databases;
pub mod ee_features;
pub mod history_tables;
pub mod interpreters;
pub mod locks;
pub mod pipelines;
pub mod schedulers;
pub mod servers;
pub mod sessions;
pub mod share;
pub mod spillers;
pub mod stream;
pub mod table_functions;
#[cfg(any(test, feature = "test-util"))]
pub mod test_kits;

mod global_services;
#[cfg(feature = "task-support")]
pub mod task;
#[cfg(feature = "task-support")]
mod task_support_context;

pub mod physical_plans;

pub use databend_common_sql as sql;
pub use databend_common_storages_factory as storages;
#[cfg(feature = "python-udf")]
pub use databend_query_script_udf_support::PYTHON_WORKER_ARG;
#[cfg(feature = "python-udf")]
pub use databend_query_script_udf_support::run_python_udf_worker;
pub use global_services::GlobalServices;
pub use table_functions::get_fuse_table_snapshot;
pub use table_functions::get_fuse_table_statistics;

/// Convert a meta service error to an ErrorCode.
pub(crate) fn meta_service_error(
    e: databend_meta_client::types::MetaError,
) -> databend_common_exception::ErrorCode {
    databend_common_exception::ErrorCode::MetaServiceError(e.to_string())
}

/// Convert a meta transaction error to an ErrorCode.
pub(crate) fn meta_txn_error(
    e: databend_common_meta_api::meta_txn_error::MetaTxnError,
) -> databend_common_exception::ErrorCode {
    databend_common_exception::ErrorCode::MetaServiceError(e.to_string())
}

/// Convert a meta client error to an ErrorCode.
pub(crate) fn meta_client_error(
    e: databend_meta_client::types::MetaClientError,
) -> databend_common_exception::ErrorCode {
    databend_common_exception::ErrorCode::MetaServiceError(e.to_string())
}
