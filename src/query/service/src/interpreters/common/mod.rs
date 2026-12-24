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

mod column;
mod finish_hook;
mod grant;
mod lineage_log;
mod maintenance_report;
mod maintenance_ttl;
mod materialized_view;
mod metrics;
mod notification;
mod ownership;
mod query_log;
mod result_cache;
pub(crate) mod segment_claim;
mod stage_purge;
mod stream;
mod table;
pub(crate) mod table_maintenance;
mod user_stage_cleanup;
mod worker;

mod log;
pub mod table_option_validation;

pub use column::*;
pub use finish_hook::QueryFinishHooks;
pub use grant::validate_grant_object_exists;
pub(crate) use lineage_log::LineageEdgeIdentity;
pub use lineage_log::LineageOrigin;
pub(crate) use lineage_log::LineageProcessMetadata;
pub(crate) use lineage_log::LineageQueryInfo;
pub(crate) use lineage_log::SemanticLineageEdge;
pub(crate) use lineage_log::build_semantic_edges;
pub(crate) use lineage_log::lineage_enabled;
pub use lineage_log::log_lineage_object_deletion;
pub use lineage_log::log_query_lineage;
pub use lineage_log::publish_lineage_logs;
pub(crate) use lineage_log::serialize_delete_edge;
pub(crate) use lineage_log::serialize_upsert_edge;
pub use log::*;
pub(crate) use maintenance_report::MaintenanceMeter;
pub(crate) use maintenance_report::MaintenanceReport;
pub(crate) use maintenance_report::MaintenanceStatus;
pub(crate) use maintenance_report::block_count;
pub(crate) use maintenance_ttl::MaintenanceTtl;
pub use materialized_view::MVSourceChange;
pub use materialized_view::check_maintenance_target;
pub use materialized_view::check_materialized_view_license;
pub use materialized_view::check_policy_target_without_materialized_view;
pub use materialized_view::check_table_options_target;
pub use materialized_view::update_materialized_view_validity;
pub use notification::get_notification_client_config;
pub use ownership::grant_table_ownership;
pub use ownership::revoke_table_ownership;
pub use query_log::InterpreterQueryLog;
pub use result_cache::result_cache_key;
pub(crate) use stage_purge::purge_stage;
pub use stream::build_update_stream_reqs;
pub(crate) use table::check_computed_mask_dependencies;
pub(crate) use table::check_expected_table_id;
pub(crate) use table::check_policy_column;
pub use table::check_referenced_computed_columns;
pub(crate) use table::requires_local_write;
pub use table::stored_computed_column_references;
pub(crate) use user_stage_cleanup::can_purge_user_stage;
pub(crate) use user_stage_cleanup::purge_replaced_user_stage;
pub(crate) use user_stage_cleanup::user_stage_cleanup_enabled;
pub use worker::get_worker_client_config;

pub use self::metrics::*;
