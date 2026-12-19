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

mod aggregate_rewriter;
mod ast_pool;
mod async_function_rewriter;
mod count_set_ops;
mod distinct_to_groupby;
mod lowering;
mod materialized_view_rewriter;
mod materialized_view_validity;
mod name_resolution;
mod stored_column;
mod type_check;
mod types;
mod udf_rewriter;
mod view_rewriter;
mod window_check;

pub use aggregate_rewriter::AggregateRewriter;
pub use ast_pool::AstPool;
pub(crate) use async_function_rewriter::AsyncFunctionRewriter;
pub use count_set_ops::CountSetOps;
pub use distinct_to_groupby::DistinctToGroupBy;
pub use materialized_view_rewriter::MaterializedViewChecker;
pub use materialized_view_rewriter::MaterializedViewRewriter;
pub use materialized_view_rewriter::MaterializedViewSortKey;
pub use materialized_view_rewriter::MaterializedViewTopN;
pub use materialized_view_rewriter::check_materialized_view_source_without_policy;
pub use materialized_view_rewriter::expand_materialized_view_star;
pub use materialized_view_rewriter::materialized_view_ident;
pub use materialized_view_rewriter::materialized_view_star_queries;
pub use materialized_view_rewriter::parse_materialized_view_query;
pub use materialized_view_rewriter::validate_materialized_view_source;
pub use materialized_view_validity::check_materialized_view_invalid;
pub use materialized_view_validity::is_materialized_view_physical_schema_changed;
pub use materialized_view_validity::record_materialized_view_schema_changed;
pub use name_resolution::IdentifierNormalizer;
pub use name_resolution::NameResolutionContext;
pub use name_resolution::NameResolutionSuggest;
pub use name_resolution::StoredKeyNormalizer;
pub use name_resolution::VariableNormalizer;
pub use name_resolution::compare_table_name;
pub use name_resolution::normalize_identifier;
pub(crate) use stored_column::StoredTableIndex;
pub(crate) use stored_column::StoredTableTemplate;
pub use stored_column::inc_stored_column_rewrite_scans;
pub(crate) use stored_column::rewrite_scalar_with_stored_columns;
pub(crate) use type_check::AdjacentDayFunction;
pub use type_check::AuthFunction;
pub(crate) use type_check::ClauseScope;
pub(crate) use type_check::CoreDefinition;
pub(crate) use type_check::CoreExprArena;
pub(crate) use type_check::CoreExprId;
pub use type_check::FullTypeCheckAdapter;
pub use type_check::GroupingKeyIdentities;
pub use type_check::NamespaceFunction;
pub use type_check::PersistedTypeCheckAdapter;
pub use type_check::SessionFunction;
pub use type_check::StageLocationParam;
pub use type_check::TypeCheckAdapter;
pub use type_check::TypeCheckDictionary;
pub use type_check::TypeCheckSubqueryPlan;
pub use type_check::TypeChecker;
pub(crate) use type_check::UdafNames;
pub use type_check::UdfAdapter;
pub(crate) use type_check::adjacent_day_function;
pub(crate) use type_check::column_masking_policy;
pub(crate) use type_check::extract_function;
pub(crate) use type_check::is_context_function;
pub(crate) use type_check::is_value_function;
pub(crate) use type_check::is_vector_distance_function;
pub(crate) use type_check::last_day_function;
pub(crate) use type_check::masking_policy_signature;
pub(crate) use type_check::sql_udf_aggregates;
pub(crate) use type_check::sql_udf_body;
pub use types::check_timestamp_ntz_enabled;
pub use types::resolve_type_name_udf;
pub use types::validate_function_arg;
pub use udf_rewriter::UDFArgVisitor;
pub(crate) use udf_rewriter::UdfRewriter;
pub use view_rewriter::ViewRewriter;
pub use window_check::WindowChecker;
