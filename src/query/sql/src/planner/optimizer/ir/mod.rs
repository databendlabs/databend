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

mod expr;
mod format;
mod group;
mod implementation;
mod memo;
mod mutation_plan;
mod property;
mod query_plan;
mod stats;

pub use databend_common_statistics::HistogramBuilder;
pub use expr::AsyncExprVisitor;
pub use expr::AsyncSExprVisitor;
pub use expr::DefaultPhysicalPlanner;
pub use expr::Expr;
pub use expr::ExprKind;
pub use expr::ExprVisitor;
pub use expr::Logical;
pub use expr::MExpr;
pub use expr::Matcher;
pub use expr::PExpr;
pub use expr::PatternExtractor;
pub use expr::Physical;
pub use expr::SExpr;
pub use expr::SExprVisitor;
pub use expr::ScanRequiredColumns;
pub use expr::Side;
pub use expr::VisitAction;
pub use group::Group;
pub use group::GroupState;
pub(crate) use group::RequiredColumns;
pub use memo::Memo;
pub use mutation_plan::MutationPlan;
pub use property::Distribution;
pub use property::DistributionEnforcer;
pub use property::Enforcer;
pub use property::PhysicalProperty;
pub use property::PropertyEnforcer;
pub use property::RelExpr;
pub use property::RelationalProperty;
pub use property::RequiredProperty;
pub use property::StatInfo;
pub use property::Statistics;
pub use query_plan::PlannedQuery;
pub use query_plan::QueryPlan;
pub use stats::ColumnStat;
pub use stats::ColumnStatSet;
pub use stats::CountMinSketchSet;
pub(crate) use stats::DEFAULT_SELECTIVITY;
pub use stats::FilterAndStrategy;
pub(crate) use stats::JoinStatsEstimator;
pub use stats::MAX_SELECTIVITY;
pub(crate) use stats::Selectivity;
pub use stats::SelectivityEstimator;
pub(crate) use stats::SelectivityVisitor;
pub use stats::StatContext;
pub use stats::TopNSet;
pub(crate) use stats::cap_stat_info_by_rows;
pub type PVisitAction = VisitAction<Physical>;
