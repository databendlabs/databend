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

//! Self-contained vertical module for vector `CLUSTER BY (..., vec_col)` planning,
//! K-means layout model training (`SharedVectorLayout` / `TransformVectorCluster`),
//! and task pipeline execution.

pub mod pipeline;
pub mod planner;
mod regions;
pub mod transform;

pub use pipeline::build_vector_task_pipeline;
pub use planner::VECTOR_LEVEL_MIXED;
pub use planner::VECTOR_LEVEL_NEW;
pub use planner::VectorFinalPlan;
pub use planner::VectorReclusterBlock;
pub use planner::VectorReclusterPlanner;
pub use planner::can_reuse_vector_stats;
pub use planner::plan_vector_round;
pub use planner::vector_final_plan;
pub use regions::fits_vector_global;
pub use transform::SharedVectorLayout;
pub use transform::TransformVectorCluster;
