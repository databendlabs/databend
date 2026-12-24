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

mod aggregate;
mod async_function_desc;
mod bind_context;
mod bind_mutation;
mod bind_query;
mod bind_table_reference;
#[allow(clippy::module_inception)]
mod binder;
/// SQL builders;
mod builders;
mod call;
mod column_binding;
mod constraint_expr;
mod copy_into_location;
mod copy_into_table;
pub mod ddl;
mod default_expr;
mod definition_scope;
mod distinct;
mod explain;
mod expr_values;
mod file_format;
mod grouped_select;
mod having;
mod inline_location;
mod insert;
mod insert_multi_table;
mod internal_column_factory;
mod kill;
mod location;
mod presign;
mod project;
mod project_set;
mod qualify;
mod replace;
mod report;
mod scalar;
mod scalar_common;
mod select;
mod select_clauses;
mod set;
mod show;
mod sort;
mod stage_location;
mod stored_column;
mod stream_column_factory;
mod system;
mod table;
mod table_args;
mod udf;
mod util;
mod virtual_column;
mod window;

pub use aggregate::AggregateInfo;
pub(crate) use aggregate::AggregateRewriter;
pub use async_function_desc::AsyncFunctionDesc;
pub(crate) use bind_context::ItemValues;
pub use bind_context::*;
pub use bind_mutation::MutationStrategy;
pub use bind_mutation::MutationType;
pub use bind_mutation::stored_computed_fields;
pub use bind_mutation::verify_pexpr_source_lazy_tables;
pub use bind_query::bind_values;
pub use bind_table_reference::is_range_join_condition;
pub use bind_table_reference::parse_result_scan_args;
pub use binder::Binder;
pub(crate) use binder::MVSourceBindings;
pub(crate) use binder::check_supported_ident_case_settings;
pub use builders::*;
pub use column_binding::ColumnBinding;
pub use column_binding::ColumnBindingBuilder;
pub use constraint_expr::ConstraintExprBinder;
pub use constraint_expr::validate_constraints_by_schema;
use databend_common_config::GlobalConfig;
pub use databend_common_expression::DummyColumnType;
pub use ddl::database::DEFAULT_S3_STORAGE_CLASS;
pub use ddl::database::DEFAULT_STORAGE_CONNECTION;
pub use ddl::database::DEFAULT_STORAGE_PATH;
pub use ddl::index::validate_table_indexes_by_schema;
pub use ddl::table::VERIFICATION_KEY as EXTERNAL_STORAGE_VERIFICATION_KEY;
pub use ddl::table::validate_security_policies_by_schema;
pub use ddl::table::verify_external_location_privileges;
pub use default_expr::DefaultExprBinder;
pub use default_expr::is_session_independent_default;
pub use definition_scope::CteResolution;
pub use definition_scope::DefinitionScope;
pub use definition_scope::ScriptVarRef;
pub use explain::ExplainConfig;
pub use file_format::parse_file_format;
pub use file_format::resolve_file_format;
pub(crate) use grouped_select::GroupedSelectItems;
pub(crate) use grouped_select::ItemForm;
pub(crate) use grouped_select::SelectItemForms;
pub(crate) use grouped_select::SelectItems;
pub use inline_location::ensure_inline_location_allowed;
pub use internal_column_factory::INTERNAL_COLUMN_FACTORY;
pub use location::get_storage_params_from_options;
pub use location::parse_history_log_uri_location;
pub use location::parse_storage_params_from_uri;
pub use location::parse_uri_location;
pub use project::SelectInfo;
pub(crate) use project_set::SetReturningAnalyzer;
pub use scalar::ScalarBinder;
pub use scalar_common::*;
pub(crate) use select_clauses::SelectClauseExprs;
pub(crate) use select_clauses::SelectClauses;
pub(crate) use select_clauses::SelectItemId;
pub(crate) use select_clauses::SelectItemSource;
pub use stage_location::StagePathAccess;
pub use stage_location::StageResolver;
pub use stage_location::parse_stage_location;
pub use stage_location::parse_stage_name;
pub use stage_location::validate_stage_files_path_traversal;
pub use stage_location::validate_stage_path_traversal;
pub use stage_location::validate_stage_path_traversal_policy;
pub use stream_column_factory::STREAM_COLUMN_FACTORY;
pub use util::TableIdentifier;
pub(crate) use util::missing_masking_policy_hint;
pub(crate) use util::missing_row_access_policy_hint;
pub use window::WindowFunctionInfo;
pub use window::WindowOrderByInfo;
pub use window::bind_window_function_info;

pub(crate) fn lineage_enabled() -> bool {
    GlobalConfig::instance().lineage.enabled()
}
