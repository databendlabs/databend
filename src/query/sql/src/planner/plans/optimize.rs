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

use databend_common_catalog::table::CompactionLimits;
use databend_common_expression::DataSchemaRef;

use crate::plans::Operator;
use crate::plans::PhysicalOperator;
use crate::plans::Plan;
use crate::plans::RelOp;

/// The maintenance of one table in several stages, run in order.
///
/// A stage is the plan its action has on its own, so that each keeps its own access check and
/// interpreter. The stages that rewrite blocks come first and build all derived data of the
/// blocks they write; a refresh comes last and fills in only the blocks they left alone.
#[derive(Clone, Debug)]
pub struct OptimizePlan {
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub stages: Vec<Plan>,
}

impl OptimizePlan {
    /// The result of the last stage is the result of the statement.
    pub fn schema(&self) -> DataSchemaRef {
        self.stages.last().map(Plan::schema).unwrap_or_default()
    }
}

#[derive(Clone, Debug)]
pub struct OptimizeCompactSegmentPlan {
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub expected_table_id: Option<u64>,
    pub num_segment_limit: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct OptimizeCompactBlock {
    pub catalog: String,
    pub database: String,
    pub table: String,
    /// Automatic maintenance must not follow a name reused by another table.
    pub expected_table_id: Option<u64>,
    pub limit: CompactionLimits,
}

impl Operator for OptimizeCompactBlock {
    fn rel_op(&self) -> RelOp {
        RelOp::CompactBlock
    }

    fn arity(&self) -> usize {
        0
    }
}

impl PhysicalOperator for OptimizeCompactBlock {}
