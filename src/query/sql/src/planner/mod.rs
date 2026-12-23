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

mod context_values;
mod format;
mod lineage;
mod metadata;
#[allow(clippy::module_inception)]
mod planner;
mod semantic;
mod statement_settings;
mod table_maintenance;

pub mod binder;
mod execution;
mod expression;
pub mod optimizer;
mod plan_cache_params;
mod planner_cache;
pub mod plans;

pub use binder::BindContext;
pub use binder::Binder;
pub use binder::ColumnBinding;
pub use binder::ColumnBindingBuilder;
pub use binder::CteResolution;
pub use binder::DefaultExprBinder;
pub use binder::DefinitionScope;
pub use binder::ScalarBinder;
pub use binder::ScriptVarRef;
pub use binder::SelectBuilder;
pub use binder::Visibility;
pub use binder::is_session_independent_default;
pub use binder::parse_result_scan_args;
pub use context_values::resolve_context_values;
pub use execution::*;
pub use expression::*;
pub use format::*;
pub use lineage::*;
pub use metadata::*;
pub use optimizer::optimize;
pub use planner::PlanExtras;
pub use planner::Planner;
pub use planner::get_query_kind;
pub use plans::DELETE_NAME;
pub use plans::INSERT_NAME;
pub use plans::InsertInputSource;
pub use plans::ScalarExpr;
pub use plans::UPDATE_NAME;
pub use semantic::*;
pub use statement_settings::apply_statement_settings;
pub use table_maintenance::RewriteItem;
