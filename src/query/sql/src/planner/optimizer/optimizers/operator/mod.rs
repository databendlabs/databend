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
mod cte;
mod decorrelate;
mod filter;
mod join;
mod runtime_filter;

pub use aggregate::HeavyHitterAggregateOptimizer;
pub use aggregate::RuleNormalizeAggregateOptimizer;
pub use aggregate::RuleStatsAggregateOptimizer;
pub use cte::CleanupUnusedCTEOptimizer;
pub use decorrelate::FlattenInfo;
pub(crate) use decorrelate::ScalarAggregateMatch;
pub use decorrelate::SubqueryDecorrelatorOptimizer;
pub use decorrelate::UnnestResult;
pub(crate) use decorrelate::function_call;
pub(crate) use decorrelate::match_scalar_aggregate;
pub use filter::DeduplicateJoinConditionOptimizer;
pub use filter::EquivalentConstantsVisitor;
pub use filter::InferFilterOptimizer;
pub use filter::JoinProperty;
pub use filter::NormalizeDisjunctiveFilterOptimizer;
pub use filter::PullUpFilterOptimizer;
pub use join::FinalizeSpatialJoinOptimizer;
pub use join::MaterializeJoinKeysOptimizer;
pub use join::SimplifyOuterJoinOptimizer;
pub use join::SingleToInnerOptimizer;
pub use runtime_filter::RuntimeFilterOptimizer;

mod eliminate_eval_scalar;
mod fold_scalar_subquery;
pub use eliminate_eval_scalar::EliminateEvalScalarOptimizer;
pub use fold_scalar_subquery::FoldScalarSubqueryOptimizer;
