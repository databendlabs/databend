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

use crate::plans::MaintenanceAuthPin;
use crate::plans::PinnedTableTarget;
use crate::plans::Plan;
use crate::plans::maintenance_report_schema;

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
    pub pinned_target: MaintenanceAuthPin<PinnedTableTarget>,
    pub stages: Vec<Plan>,
}

impl OptimizePlan {
    pub fn schema(&self) -> DataSchemaRef {
        maintenance_report_schema()
    }
}

#[derive(Clone, Debug)]
pub struct OptimizeCompactSegmentPlan {
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub pinned_target: MaintenanceAuthPin<PinnedTableTarget>,
    pub num_segment_limit: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct OptimizeCompactBlockPlan {
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub pinned_target: MaintenanceAuthPin<PinnedTableTarget>,
    pub limit: CompactionLimits,
}
