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

mod async_crash_me;
mod billing_usage_daily;
mod copy_history;
pub(crate) mod fuse_vacuum2;
mod get_lineage;
#[cfg(feature = "storage-stage")]
pub(crate) mod infer_schema;
mod inspect_parquet;
mod list_stage;
mod numbers;
mod others;
mod policy_references;
#[cfg(feature = "task-support")]
mod private_task_cancel;
#[cfg(feature = "task-support")]
mod private_task_history;
mod send_notification;
mod show_grants;
mod show_roles;
mod show_sequences;
mod show_variables;
mod srf;
mod sync_crash_me;
mod system;
mod table_function;
mod table_function_factory;
mod table_visibility;
mod tag_references;
mod temporary_tables_table;
mod udf_table;

pub use billing_usage_daily::BillingUsageDailyTable;
pub use copy_history::CopyHistoryTable;
pub(crate) use get_lineage::DecodedEdges;
pub use get_lineage::GetLineageTable;
pub(crate) use get_lineage::LineageEdgeReader;
pub(crate) use get_lineage::RawLineageEdge;
#[cfg(test)]
pub(crate) use get_lineage::TestEdge;
#[cfg(test)]
pub(crate) use get_lineage::decode_test_edges;
pub use numbers::NumbersPartInfo;
pub use numbers::NumbersTable;
pub use numbers::generate_numbers_parts;
pub use others::LicenseInfoTable;
pub use policy_references::PolicyReferencesTable;
#[cfg(feature = "task-support")]
pub use private_task_cancel::PrivateTaskCancelTable;
#[cfg(feature = "task-support")]
pub use private_task_history::PrivateTaskHistoryTable;
pub use system::TableStatisticsFunc;
pub use system::get_fuse_table_snapshot;
pub use system::get_fuse_table_statistics;
pub use table_function::TableFunction;
pub use table_function_factory::TableFunctionFactory;
pub use tag_references::TagReferencesTable;
pub use temporary_tables_table::TemporaryTablesTable;
pub use udf_table::UDTFTable;
