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

use std::fmt::Display;
use std::fmt::Formatter;
use std::sync::LazyLock;

use databend_common_exception::Result;
use num_derive::FromPrimitive;
use num_derive::ToPrimitive;

use crate::optimizer::ir::Matcher;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimizers::rule::TransformResult;

pub static DEFAULT_REWRITE_RULES: LazyLock<Vec<RuleID>> = LazyLock::new(|| {
    vec![
        RuleID::EliminateSort,
        RuleID::DeduplicateSort,
        RuleID::EliminateUnion,
        RuleID::MergeEvalScalar,
        // Filter
        RuleID::NormalizeScalarFilter,
        RuleID::FilterNulls,
        RuleID::EliminateFilter,
        RuleID::MergeFilter,
        RuleID::PushDownFilterUnion,
        RuleID::PushDownFilterAggregate,
        RuleID::PushDownFilterWindow,
        RuleID::PushDownFilterWindowTopN,
        RuleID::PushDownWindowTopNEvalScalar,
        RuleID::PushDownFilterSort,
        RuleID::PushDownFilterEvalScalar,
        RuleID::PushDownFilterJoin,
        RuleID::PushDownFilterProjectSet,
        // Limit
        RuleID::MergeLimit,
        RuleID::PushDownLimit,
        RuleID::PushDownLimitUnion,
        RuleID::PushDownSortEvalScalar,
        RuleID::PushDownLimitEvalScalar,
        RuleID::PushDownLimitSort,
        RuleID::PushDownLimitWindow,
        RuleID::PushDownRankLimitAggregate,
        RuleID::PushDownLimitOuterJoin,
        RuleID::PushDownLimitScan,
        RuleID::SemiToInnerJoin,
        RuleID::FoldCountAggregate,
        RuleID::TryApplyMaterializedView,
        // After TryApplyMaterializedView, which matches the aggregate as written.
        RuleID::SplitGroupedCountDistinct,
        RuleID::PushDownFilterScan,
        RuleID::PushDownPrewhere, /* PushDownPrwhere should be after all rules except PushDownFilterScan */
        RuleID::PushDownSortScan, // PushDownSortScan should be after PushDownPrewhere
        RuleID::PushDownSortFilterScan, // PushDownSortFilterScan should be after PushDownFilterScan
        RuleID::PushDownTopNUnionScan,
        RuleID::PushDownLimitFilterScan,
        RuleID::HierarchicalGroupingSetsToUnion, // Hierarchical grouping sets optimization
        RuleID::GroupingSetsToUnion,             // Fall back to union approach
    ]
});

pub type RulePtr = Box<dyn Rule>;

pub trait Rule {
    fn id(&self) -> RuleID;

    fn name(&self) -> String {
        self.id().to_string()
    }

    fn apply_matcher(&self, _: usize, s_expr: &SExpr, state: &mut TransformResult) -> Result<()> {
        self.apply(s_expr, state)
    }

    fn apply(&self, s_expr: &SExpr, state: &mut TransformResult) -> Result<()>;

    fn matchers(&self) -> &[Matcher];

    fn transformation(&self) -> bool {
        true
    }
}

// If add a new rule, please add it to the operator's corresponding `transformation_candidate_rules`
// Such as `PushDownFilterAggregate` is related to `Filter` operator.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash, FromPrimitive, ToPrimitive)]
pub enum RuleID {
    // Rewrite rules
    EliminateUnion,
    NormalizeScalarFilter,
    PushDownFilterAggregate,
    PushDownFilterEvalScalar,
    FilterNulls,
    PushDownFilterUnion,
    PushDownFilterJoin,
    PushDownFilterScan,
    PushDownFilterSort,
    PushDownFilterProjectSet,
    PushDownFilterAsyncFunction,
    PushDownFilterWindow,
    PushDownFilterWindowTopN,
    PushDownWindowTopNEvalScalar,
    MergeLimit,
    PushDownLimit,
    PushDownLimitUnion,
    PushDownLimitOuterJoin,
    PushDownLimitEvalScalar,
    PushDownLimitSort,
    PushDownLimitWindow,
    PushDownRankLimitAggregate,
    PushDownLimitScan,
    PushDownSortEvalScalar,
    PushDownSortScan,
    PushDownSortFilterScan,
    PushDownTopNUnionScan,
    PushDownLimitFilterScan,
    SemiToInnerJoin,
    EliminateEvalScalar,
    EliminateFilter,
    EliminateSort,
    DeduplicateSort,
    MergeEvalScalar,
    MergeFilter,
    GroupingSetsToUnion,
    HierarchicalGroupingSetsToUnion,
    FoldCountAggregate,
    SplitGroupedCountDistinct,
    PushDownPrewhere,
    TryApplyMaterializedView,
    EliminateSelfJoin,
    CommuteJoin,

    // Exploration rules
    CommuteJoinBaseTable,
    LeftExchangeJoin,
    EagerAggregation,

    // Mutation rules
    MergeFilterIntoMutation,
}

impl Display for RuleID {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            RuleID::FilterNulls => write!(f, "FilterNulls"),
            RuleID::PushDownFilterUnion => write!(f, "PushDownFilterUnion"),
            RuleID::PushDownFilterEvalScalar => write!(f, "PushDownFilterEvalScalar"),
            RuleID::PushDownFilterJoin => write!(f, "PushDownFilterJoin"),
            RuleID::PushDownFilterScan => write!(f, "PushDownFilterScan"),
            RuleID::PushDownFilterSort => write!(f, "PushDownFilterSort"),
            RuleID::PushDownFilterProjectSet => write!(f, "PushDownFilterProjectSet"),
            RuleID::PushDownFilterAsyncFunction => write!(f, "PushDownFilterAsyncFunction"),
            RuleID::MergeLimit => write!(f, "MergeLimit"),
            RuleID::PushDownLimit => write!(f, "PushDownLimit"),
            RuleID::PushDownLimitUnion => write!(f, "PushDownLimitUnion"),
            RuleID::PushDownLimitOuterJoin => write!(f, "PushDownLimitOuterJoin"),
            RuleID::PushDownLimitEvalScalar => write!(f, "PushDownLimitEvalScalar"),
            RuleID::PushDownLimitSort => write!(f, "PushDownLimitSort"),
            RuleID::PushDownRankLimitAggregate => write!(f, "PushDownRankLimitAggregate"),
            RuleID::PushDownFilterAggregate => write!(f, "PushDownFilterAggregate"),
            RuleID::PushDownLimitScan => write!(f, "PushDownLimitScan"),
            RuleID::PushDownSortScan => write!(f, "PushDownSortScan"),
            RuleID::PushDownSortFilterScan => write!(f, "PushDownSortFilterScan"),
            RuleID::PushDownTopNUnionScan => write!(f, "PushDownTopNUnionScan"),
            RuleID::PushDownLimitFilterScan => write!(f, "PushDownLimitFilterScan"),
            RuleID::PushDownSortEvalScalar => write!(f, "PushDownSortEvalScalar"),
            RuleID::PushDownLimitWindow => write!(f, "PushDownLimitWindow"),
            RuleID::PushDownFilterWindow => write!(f, "PushDownFilterWindow"),
            RuleID::PushDownFilterWindowTopN => write!(f, "PushDownFilterWindowTopN"),
            RuleID::PushDownWindowTopNEvalScalar => write!(f, "PushDownWindowTopNEvalScalar"),
            RuleID::EliminateEvalScalar => write!(f, "EliminateEvalScalar"),
            RuleID::EliminateFilter => write!(f, "EliminateFilter"),
            RuleID::EliminateSort => write!(f, "EliminateSort"),
            RuleID::DeduplicateSort => write!(f, "DeduplicateSort"),
            RuleID::MergeEvalScalar => write!(f, "MergeEvalScalar"),
            RuleID::MergeFilter => write!(f, "MergeFilter"),
            RuleID::NormalizeScalarFilter => write!(f, "NormalizeScalarFilter"),
            RuleID::GroupingSetsToUnion => write!(f, "GroupingSetsToUnion"),
            RuleID::HierarchicalGroupingSetsToUnion => write!(f, "HierarchicalGroupingSetsToUnion"),
            RuleID::FoldCountAggregate => write!(f, "FoldCountAggregate"),
            RuleID::SplitGroupedCountDistinct => write!(f, "SplitGroupedCountDistinct"),
            RuleID::PushDownPrewhere => write!(f, "PushDownPrewhere"),
            RuleID::EliminateSelfJoin => write!(f, "EliminateSelfJoin"),

            RuleID::CommuteJoin => write!(f, "CommuteJoin"),
            RuleID::CommuteJoinBaseTable => write!(f, "CommuteJoinBaseTable"),
            RuleID::LeftExchangeJoin => write!(f, "LeftExchangeJoin"),
            RuleID::EagerAggregation => write!(f, "EagerAggregation"),
            RuleID::TryApplyMaterializedView => write!(f, "TryApplyMaterializedView"),
            RuleID::SemiToInnerJoin => write!(f, "SemiToInnerJoin"),
            RuleID::EliminateUnion => write!(f, "EliminateUnion"),

            RuleID::MergeFilterIntoMutation => write!(f, "MergeFilterIntoMutation"),
        }
    }
}
