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

mod cardinality;
mod column_stat;
mod constraint;
mod contains;
mod join;
mod join_column;
mod join_condition;
mod selectivity;

pub(crate) use cardinality::cap_stat_info_by_rows;
pub use column_stat::*;
use databend_common_expression::FunctionContext;
use databend_common_settings::Settings;
pub(crate) use join::JoinStatsEstimator;
pub(crate) use selectivity::DEFAULT_SELECTIVITY;
pub use selectivity::FilterAndStrategy;
pub use selectivity::MAX_SELECTIVITY;
pub(crate) use selectivity::Selectivity;
pub use selectivity::SelectivityEstimator;
pub(crate) use selectivity::SelectivityVisitor;

#[derive(Clone, Debug)]
pub struct StatContext {
    /// Estimates do not enter the plan, so their evaluations are not recorded for the planner
    /// cache. A rule that turns an estimate into a plan value records it explicitly.
    pub function_context: FunctionContext,
    pub filter_and_strategy: FilterAndStrategy,
}

impl StatContext {
    /// For callers without query settings, such as standalone statistics unit tests.
    pub fn without_settings(function_context: FunctionContext) -> Self {
        Self {
            function_context: function_context.untracked(),
            filter_and_strategy: FilterAndStrategy::Independent,
        }
    }

    pub fn new(function_context: FunctionContext, settings: &Settings) -> Self {
        let filter_and_strategy = settings
            .get_filter_and_strategy()
            .ok()
            .and_then(|value| FilterAndStrategy::parse(&value))
            .unwrap_or(FilterAndStrategy::Independent);
        Self {
            function_context: function_context.untracked(),
            filter_and_strategy,
        }
    }
}
