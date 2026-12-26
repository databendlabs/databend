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
use databend_common_meta_app::schema::SecondaryIndexBinding;

use crate::plans::Operator;
use crate::plans::PhysicalOperator;
use crate::plans::RelOp;

#[derive(Clone, Debug)]
pub struct OptimizeCompactSegmentPlan {
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub num_segment_limit: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct OptimizeCompactBlock {
    pub catalog: String,
    pub database: String,
    pub table: String,
    /// Automatic maintenance must not follow a name reused by another table.
    pub expected_table_id: Option<u64>,
    /// Set when the table is the hidden table of a SECONDARY index: it has no name to look
    /// up and is reached through this binding.
    pub secondary_index: Option<SecondaryIndexBinding>,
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
